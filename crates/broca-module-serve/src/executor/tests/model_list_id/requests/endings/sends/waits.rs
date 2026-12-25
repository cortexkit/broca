//! Sends that wait for a slow refresh of the model list: what they are answered when their time is
//! up, what goes on meanwhile, and the order in which they get in.

use super::*;
use std::time::Instant;

pub(super) type Asking = tokio::task::JoinHandle<Result<SendResponse, ServeError>>;

/// [`ask`], going on by itself.
fn asking(broca: &Arc<Broca>, id: &'static str, text: &'static str, how: How) -> Asking {
    let broca = broca.clone();
    tokio::spawn(async move { ask(&broca, id, text, how).await })
}

async fn stop(broca: Arc<Broca>) {
    let broca = Arc::try_unwrap(broca).unwrap_or_else(|_| panic!("a send still goes on"));
    broca.stop().await;
}

/// Waits until `count` refreshes were asked for in all.
pub(super) async fn reads(lists: &Lists, count: u64) {
    broca_test_support::wait_until("the list is being read", || async {
        match lists.reads() {
            reads if reads == count => Ok(()),
            reads => Err(format!("{reads} reads")),
        }
    })
    .await
}

/// Long enough for a send that was just made to join the ones that wait. A send that takes longer
/// comes later still, so this can hide a wrong order but never report one.
async fn joins_the_line() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// The model answers its next request, whose words and token limit are returned.
async fn answers_next(model: &mut Model) -> (Vec<String>, Value) {
    let request = model.next().await;
    let texts = request.texts().into_iter().map(str::to_owned).collect();
    let limit = request.body["max_tokens"].clone();
    request.answering().await.finish().await;
    (texts, limit)
}

/// The refresh is still going on when something else is learnt, or when the send's time is up. The
/// answer is the one for what is known then, not for the record that started the refresh. The send
/// leaves nothing behind, and is admitted when it is made again after the refresh.
#[tokio::test]
async fn a_send_whose_list_is_not_there_in_time_is_answered_by_what_is_known_then() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::a_send_whose_list_is_not_there_in_time_is_answered_by_what_is_known_then",
    ) {
        return;
    }
    /// What happens while the refresh is held.
    enum Meanwhile {
        Nothing,
        Seen(Option<CatalogTrust>),
        /// The same, and then the refresh fails.
        SeenThenFails(Option<CatalogTrust>),
        Found(Served),
    }
    use Meanwhile::{Found, Nothing, Seen, SeenThenFails};
    let withdrawn_refusal = json!({"code": "catalog_withdrawn", "detail": {}});
    let caused = |cause: &str| json!({"code": "catalog_withdrawn", "detail": {"cause": cause}});
    let failed = caused("model_list_refresh_failed");
    let unreadable = caused("trust_record_unreadable");
    let transient = json!({"code": "transient", "detail": {"class": "transient"}});
    let pending = || Some(record(CatalogTrustState::FirstReleasePending, B, 4));

    let computer = Computer::new("wait-limit").await;
    let mut model = Model::start().await;
    let _list = install_catalog(list(Some(A), 1111));
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
    answers_next(&mut model).await;
    broca.ended("r0").await;

    for (name, older, has_list, meanwhile, refusal, in_time) in [
        ("saved", false, true, Nothing, &failed, false),
        ("no-list", false, false, Nothing, &transient, false),
        ("older-catalog", true, true, Nothing, &transient, false),
        ("no-answer", false, true, Seen(None), &unreadable, false),
        (
            "withdrawn",
            false,
            true,
            Seen(Some(withdrawn())),
            &withdrawn_refusal,
            true,
        ),
        ("pending", false, true, Seen(pending()), &transient, true),
        (
            "withdrawn-fails",
            false,
            true,
            SeenThenFails(Some(withdrawn())),
            &withdrawn_refusal,
            true,
        ),
        (
            "pending-fails",
            false,
            true,
            SeenThenFails(pending()),
            &transient,
            true,
        ),
        (
            "page-withdrawn",
            false,
            true,
            Found(Served::Withdrawn),
            &withdrawn_refusal,
            true,
        ),
    ] {
        let empty = Arc::new(CatalogCache::empty());
        let _held = install_catalog(if has_list { list(Some(A), 1111) } else { empty });
        turn(&broca.trust, Some(verified(B)));
        if older {
            broca.trust.answer_legacy();
        }
        lists.serve(Served::Held);
        let before = log(&broca).await;
        let read_before = lists.reads();

        let began = Instant::now();
        let changes = async {
            reads(&lists, read_before + 1).await;
            match meanwhile {
                Nothing => {}
                // The check that is in force expires within a second.
                Seen(seen) => broca.trust.answer(seen),
                SeenThenFails(seen) => {
                    turn(&broca.trust, seen);
                    lists.serve(Served::Nothing);
                }
                Found(served) => lists.serve(served),
            }
        };
        let (answer, ()) = tokio::join!(ask(&broca, name, "again", QUEUE), changes);
        let took = began.elapsed();
        assert_eq!(&refused(answer), refusal, "{name}");
        assert_eq!(took < Duration::from_secs(2), in_time, "{name}: {took:?}");
        model.assert_no_request();
        assert_eq!(log(&broca).await, before, "{name}");

        // The refresh went on. What it brings admits nobody by itself.
        lists.serve(Served::List(list(Some(B), 2222)));
        turn(&broca.trust, Some(verified(B)));
        broca_test_support::wait_until("the refresh ends", || async {
            let refresh = lists.refresh.lock().unwrap().clone().unwrap();
            let ended = refresh.borrow().is_some();
            ended.then_some(()).ok_or("it goes on".to_owned())
        })
        .await;
        assert_eq!(log(&broca).await, before, "{name}");
        model.assert_no_request();
        let again = ask(&broca, name, "again", QUEUE).await;
        assert!(is_active(&again, name), "{name}: {again:?}");
        assert_eq!(answers_next(&mut model).await.1, 2222);
        assert_eq!(broca.ended(name).await["state"], "completed");
    }
    broca.stop().await;
}

/// An interrupt waits for its list, with another send behind it, while a run goes on. The run's
/// status is read and the run is stopped meanwhile, which decides nothing about the two. When the
/// list comes, the interrupt goes first, and both run once under the new list.
#[tokio::test]
async fn a_run_is_read_and_stopped_while_sends_wait_and_they_go_in_the_order_they_came() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::a_run_is_read_and_stopped_while_sends_wait_and_they_go_in_the_order_they_came",
    ) {
        return;
    }
    for how in [[INTERRUPT, QUEUE], [QUEUE, INTERRUPT]] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("wait-stop-{:?}", how[0].is_interrupt())).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        let broca = Arc::new(broca);
        assert!(is_active(&ask(&broca, "r1", "hello", QUEUE).await, "r1"));
        let _open = model.next().await.answering().await;

        turn(&broca.trust, Some(verified(B)));
        lists.serve(Served::Held);
        let before = log(&broca).await;
        let first = asking(&broca, "first", "one", how[0]);
        reads(&lists, 1).await;
        let second = asking(&broca, "second", "two", how[1]);
        joins_the_line().await;
        assert_eq!(
            broca.status_in("r1", &["active"]).await["state"],
            "active",
            "the run goes on"
        );
        assert_eq!(log(&broca).await, before);
        let run = RunId("r1".into());
        let now = broca_records::record::RunCancelAt::Now;
        let stopped = broca.registry.route_cancel_at(&session(), run, now).await;
        assert!(
            matches!(stopped, Ok(broca_module::session_cmd::CancelOutcome::Ack)),
            "{stopped:?}"
        );
        broca.status_in("r1", &["cancelled"]).await;
        assert!(!first.is_finished() && !second.is_finished());
        model.assert_no_request();

        lists.serve(Served::List(list(Some(B), 2222)));
        // The one behind is admitted while the first runs: it waits for its end, or ends it.
        let first = first.await.unwrap();
        assert!(is_active(&first, "first"), "{first:?}");
        let second = second.await.unwrap();
        assert!(is_pending(&second), "{second:?}");
        let mut request;
        if how[1].is_interrupt() {
            broca.status_in("first", &["cancelled"]).await;
            request = model.next().await;
            // The first one may have sent its request before it was ended.
            if request.texts().last() == Some(&"one") {
                request = model.next().await;
            }
        } else {
            let (texts, limit) = answers_next(&mut model).await;
            assert_eq!(
                (texts.last().unwrap().as_str(), limit),
                ("one", json!(2222))
            );
            assert_eq!(broca.ended("first").await["state"], "completed");
            request = model.next().await;
        }
        assert_eq!(request.texts().last(), Some(&"two"));
        assert_eq!(request.body["max_tokens"], 2222);
        request.answering().await.finish().await;
        assert_eq!(broca.ended("second").await["state"], "completed");
        for id in ["first", "second"] {
            let run = journal(&broca.records().await, id);
            assert_eq!(run.trust_id.as_deref(), Some(B), "{id}");
        }
        assert_eq!(lists.reads(), 1);
        model.assert_no_request();
        stop(broca).await;
    }
}

/// Two copies of one send and another send wait together, for a session that doesn't exist yet and
/// for one that does. The copies start one run and get the same receipt. The other send, which
/// came last, runs after it.
#[tokio::test]
async fn copies_of_a_waiting_send_start_one_run_before_a_later_send() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::copies_of_a_waiting_send_start_one_run_before_a_later_send",
    ) {
        return;
    }
    let computer = Computer::new("wait-copies").await;
    let mut model = Model::start().await;
    let _list = install_catalog(list(Some(A), 1111));
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let broca = Arc::new(broca);
    for (round, [id, later]) in [["new", "new-2"], ["old", "old-2"]].into_iter().enumerate() {
        let exists = broca.registry.session_written(&session()).unwrap();
        assert_eq!(exists, round == 1);
        let _held = install_catalog(list(Some(A), 1111));
        turn(&broca.trust, Some(verified(B)));
        lists.serve(Served::Held);
        let one = asking(&broca, id, "one", QUEUE);
        reads(&lists, round as u64 + 1).await;
        let copy = asking(&broca, id, "one", QUEUE);
        joins_the_line().await;
        let two = asking(&broca, later, "two", QUEUE);
        joins_the_line().await;
        assert_eq!(broca.registry.session_written(&session()).unwrap(), exists);

        lists.serve(Served::List(list(Some(B), 2222)));
        for copy in [one, copy] {
            let answer = copy.await.unwrap();
            let Ok(SendResponse::Active { run_id, delivered }) = answer else {
                panic!("{answer:?}");
            };
            assert_eq!(run_id, id);
            assert_eq!(delivered.unwrap().r#ref.as_deref(), Some(id));
        }
        let two = two.await.unwrap();
        assert!(is_pending(&two), "{two:?}");
        for (id, text) in [(id, "one"), (later, "two")] {
            let (texts, limit) = answers_next(&mut model).await;
            assert_eq!((texts.last().unwrap().as_str(), limit), (text, json!(2222)));
            assert_eq!(broca.ended(id).await["state"], "completed");
            let run = journal(&broca.records().await, id);
            assert_eq!((run.steps_started, run.attempts), (1, vec![Some(200)]));
        }
        model.assert_no_request();
    }
    stop(broca).await;
}

/// An interrupt's time runs out during a slow refresh. The run it would have ended goes on, also
/// once the refresh is done. A send that came later has time left, waits for the same refresh and
/// is admitted by it. The refused send is still free to be made again.
#[tokio::test]
async fn a_refresh_too_slow_for_one_send_admits_a_later_one_and_ends_no_run() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::a_refresh_too_slow_for_one_send_admits_a_later_one_and_ends_no_run",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("wait-shared").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let broca = Arc::new(broca);
    assert!(is_active(&ask(&broca, "r1", "hello", QUEUE).await, "r1"));
    let open = model.next().await.answering().await;

    turn(&broca.trust, Some(verified(B)));
    lists.serve(Served::Held);
    let before = log(&broca).await;
    let early = asking(&broca, "early", "stop", INTERRUPT);
    reads(&lists, 1).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let late = asking(&broca, "late", "next", QUEUE);
    let early = refused(early.await.unwrap());
    assert_eq!(early["detail"]["cause"], "model_list_refresh_failed");
    assert!(!late.is_finished());
    assert_eq!(log(&broca).await, before);

    lists.serve(Served::List(list(Some(B), 2222)));
    let late = late.await.unwrap();
    assert!(is_pending(&late), "{late:?}");
    assert_eq!(lists.reads(), 1);
    model.assert_no_request();
    open.finish().await;
    assert_eq!(broca.ended("r1").await["state"], "completed");
    let (texts, limit) = answers_next(&mut model).await;
    assert_eq!(texts, ["hello", "done", "next"]);
    assert_eq!(limit, 2222);
    assert_eq!(broca.ended("late").await["state"], "completed");

    let again = ask(&broca, "early", "stop", INTERRUPT).await;
    assert!(is_active(&again, "early"), "{again:?}");
    answers_next(&mut model).await;
    assert_eq!(broca.ended("early").await["state"], "completed");
    stop(broca).await;
}

/// One send waits for its sign-in with others behind it. The caller of one of them stops waiting
/// and makes its send again. However long the first one took, nobody is refused for it, and the
/// send that was made twice is admitted once, in its turn.
#[tokio::test]
async fn a_send_made_again_behind_a_slow_sign_in_is_admitted_once() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::a_send_made_again_behind_a_slow_sign_in_is_admitted_once",
    ) {
        return;
    }
    // The list is read before the first send goes on to its sign-in, or needn't be.
    for refreshes in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("wait-gone-{refreshes}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        let broca = Arc::new(broca);
        assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
        answers_next(&mut model).await;
        broca.ended("r0").await;

        let list_id = if refreshes { B } else { A };
        turn(&broca.trust, Some(verified(list_id)));
        lists.serve(Served::Held);
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let first = asking(&broca, "first", "one", QUEUE);
        if refreshes {
            reads(&lists, 1).await;
        }
        let gone = asking(&broca, "second", "two", QUEUE);
        joins_the_line().await;
        lists.serve(Served::List(list(Some(B), 2222)));
        at_the_vault.await.unwrap();
        // The list has to be checked again for whoever comes next.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        gone.abort();
        assert!(gone.await.unwrap_err().is_cancelled());
        let again = asking(&broca, "second", "two", QUEUE);
        joins_the_line().await;
        assert!(!first.is_finished() && !again.is_finished());

        release.send(()).unwrap();
        let first = first.await.unwrap();
        assert!(is_active(&first, "first"), "{first:?}");
        let again = again.await.unwrap();
        assert!(is_pending(&again), "{again:?}");
        for (id, text) in [("first", "one"), ("second", "two")] {
            let (texts, _) = answers_next(&mut model).await;
            assert_eq!(texts.last().unwrap(), text);
            assert_eq!(broca.ended(id).await["state"], "completed");
            let run = journal(&broca.records().await, id);
            assert_eq!(run.trust_id.as_deref(), Some(list_id), "{id}");
            assert_eq!(run.attempts, [Some(200)], "{id}");
        }
        model.assert_no_request();
        assert_eq!(lists.reads(), u64::from(refreshes));
        stop(broca).await;
    }
}

/// The program stops while a send waits for its list, for a session that doesn't exist yet and for
/// one that does. The send hears so at once, not when the list arrives or its time is up.
#[tokio::test]
async fn a_send_that_waits_for_its_list_hears_at_once_that_the_program_stops() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::waits::a_send_that_waits_for_its_list_hears_at_once_that_the_program_stops",
    ) {
        return;
    }
    for exists in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("wait-program-stops-{exists}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        let broca = Arc::new(broca);
        if exists {
            assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
            answers_next(&mut model).await;
            broca.ended("r0").await;
        }
        turn(&broca.trust, Some(verified(B)));
        lists.serve(Served::Held);
        let send = asking(&broca, "waits", "again", QUEUE);
        reads(&lists, 1).await;

        let (stopped, answer) = broca_test_support::wait_for(
            "the program to stop and answer the waiting send",
            async { tokio::join!(broca.registry.stop_and_seal(), send) },
            String::new,
        )
        .await;
        assert!(stopped);
        let answer = answer.unwrap();
        assert!(
            matches!(answer, Err(ServeError::ModuleStopping(_))),
            "{answer:?}"
        );
        assert_eq!(
            broca.registry.session_written(&session()).unwrap(),
            exists,
            "the send creates no session"
        );
        model.assert_no_request();
        stop(broca).await;
    }
}
