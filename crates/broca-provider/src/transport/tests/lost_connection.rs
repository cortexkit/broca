//! Whole steps whose connection is lost after the request went out, on a computer that may have no
//! network by then. The request goes over a real connection to a server here, so the clock is
//! real until the network is found away.

use super::*;
use crate::transport::{
    network_retry::NetworkRetry, retry_wait::Backoff, AttemptFailure, RetryClock, StepSeal,
};
use std::sync::atomic::AtomicBool;

/// A network that is away from the first question on. Tokio's clock stands still from then until
/// the network is back, so that an hour passes at once.
pub(in crate::transport) struct Away {
    /// For how long, or for good.
    lasts: Option<Duration>,
    /// Whether a request goes out afterwards, for which the clock has to run again.
    sends_afterwards: bool,
    since: std::sync::OnceLock<Instant>,
    clock_stands: AtomicBool,
    /// How many connections were tried.
    pub(in crate::transport) asked: Arc<AtomicUsize>,
}

impl Away {
    fn new(lasts: Option<Duration>) -> Self {
        Self {
            lasts,
            sends_afterwards: true,
            since: Default::default(),
            clock_stands: AtomicBool::new(false),
            asked: Arc::default(),
        }
    }

    pub(in crate::transport) fn lasting(time: Duration) -> Self {
        Self::new(Some(time))
    }
}

#[async_trait::async_trait]
impl Dial for Away {
    async fn connects(&self, _: &str, _: u16) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let since = *self.since.get_or_init(Instant::now);
        let back = self.lasts.is_some_and(|lasts| since.elapsed() >= lasts);
        if !back && !self.clock_stands.swap(true, Ordering::SeqCst) {
            tokio::time::pause();
        }
        if back && self.sends_afterwards && self.clock_stands.swap(false, Ordering::SeqCst) {
            tokio::time::resume();
        }
        back
    }
}

/// What the server does with a request.
#[derive(Clone, Copy, Debug)]
enum Does {
    /// Answers it, and keeps the connection for the next one.
    Answers,
    /// Closes the connection without a word.
    SaysNothing,
    /// Closes the connection in the middle of the answer.
    Cuts,
    /// Answers with a status that is tried again.
    Refuses,
    /// Keeps the connection open and never says a word.
    Hangs,
    /// Sends the head of an answer, and then nothing any more.
    HangsAfterTheHead,
}

/// The number of the connection a request came on, and its body.
type Received = (usize, Vec<u8>);

/// A step whose requests go to a server that follows a script.
struct Losing {
    provider: LiveProvider<RetryTestFamily>,
    requests: Arc<Mutex<Vec<Received>>>,
    asked: Arc<AtomicUsize>,
}

impl Losing {
    async fn new(script: impl IntoIterator<Item = Does>, network: Away) -> Self {
        let asked = Arc::clone(&network.asked);
        Self::over(script, network, asked).await
    }

    async fn over(
        script: impl IntoIterator<Item = Does>,
        network: impl Dial + 'static,
        asked: Arc<AtomicUsize>,
    ) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let mut script = script.into_iter().collect::<Vec<_>>().into_iter();
        tokio::spawn(async move {
            let mut connection = 0;
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                connection += 1;
                loop {
                    let body = read_http_request_body(&mut socket).await;
                    seen.lock().unwrap().push((connection, body));
                    let (answer, keeps) = match script.next().expect("a request too many") {
                        Does::Answers => ("200 OK\r\nContent-Length: 7\r\n\r\nsuccess", true),
                        Does::SaysNothing => break,
                        Does::Cuts => ("200 OK\r\nContent-Length: 99\r\n\r\nsucc", false),
                        Does::Refuses => (
                            "500 No\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}",
                            false,
                        ),
                        Does::Hangs => {
                            hang(socket);
                            break;
                        }
                        Does::HangsAfterTheHead => {
                            let head = b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n";
                            socket.write_all(head).await.unwrap();
                            hang(socket);
                            break;
                        }
                    };
                    let answer = format!("HTTP/1.1 {answer}");
                    socket.write_all(answer.as_bytes()).await.unwrap();
                    if !keeps {
                        break;
                    }
                }
            }
        });
        let url = format!("http://api.anthropic.com:{}", address.port());
        let mut provider = retry_test_provider_at(url);
        provider.client = ProviderHttpClient::resolving_anthropic_api_to(address, false);
        provider.client.network = Arc::new(Network::new(network, no_proxy()));
        Self {
            provider,
            requests,
            asked,
        }
    }

    async fn step(&self, seal: ShutdownSeal, cancel: CancellationToken) -> Step {
        let opts = CallOptions::new(Vec::new());
        Step::start(&self.provider, "r1", opts, seal, cancel).await
    }

    async fn whole_step(&self, seal: ShutdownSeal) -> Vec<NormalizedEvent> {
        let events = self.step(seal, Default::default()).await.ended().await;
        assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
        events
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

/// Keeps the connection open for good. Tokio's clock stands still from then on, so that the time a
/// request may wait for an answer passes at once.
fn hang(socket: tokio::net::TcpStream) {
    tokio::time::pause();
    tokio::spawn(async move {
        let _open = socket;
        std::future::pending::<()>().await
    });
}

/// A network for requests that hang. It lets the clock run again before the next request goes out.
struct AfterHangs {
    /// How many checks still find a network, before it goes away.
    there: AtomicUsize,
    away: Away,
}

impl AfterHangs {
    fn new(there: usize, away_for: Duration) -> Self {
        Self {
            there: AtomicUsize::new(there),
            away: Away {
                clock_stands: AtomicBool::new(true),
                ..Away::lasting(away_for)
            },
        }
    }
}

#[async_trait::async_trait]
impl Dial for AfterHangs {
    async fn connects(&self, host: &str, port: u16) -> bool {
        let there = self.there.load(Ordering::SeqCst);
        if there == 0 {
            return self.away.connects(host, port).await;
        }
        self.there.store(there - 1, Ordering::SeqCst);
        self.away.asked.fetch_add(1, Ordering::SeqCst);
        tokio::time::resume();
        true
    }
}

fn outcomes(events: &[NormalizedEvent]) -> Vec<AttemptOutcome> {
    let attempts = attempt_records(events);
    for (ordinal, attempt) in attempts.iter().enumerate() {
        assert_eq!(attempt.attempt, ordinal as u32);
    }
    attempts
        .iter()
        .map(|attempt| attempt.outcome.clone())
        .collect()
}

/// The network goes away between two messages, and the second one takes the connection of the
/// first.
async fn waits_out_an_outage(how: Does, lost: AttemptOutcome) {
    let outage = 31 * MINUTE;
    let losing = Losing::new([Does::Answers, how, Does::Answers], Away::lasting(outage)).await;
    losing.whole_step(chat()).await;
    assert_eq!(losing.asked(), 0, "nothing was lost yet");

    let started = Instant::now();
    let events = losing.whole_step(chat()).await;
    assert!(started.elapsed() >= outage);
    assert_eq!(outcomes(&events), [lost, AttemptOutcome::Complete]);
    // The lost attempt counts as a retry, and the wait as none.
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Control(ProviderControl::Finished {
            retries_used: 1,
            ..
        })
    )));
    // No delay of the ordinary retry was shown before the wait or after it.
    let awaits = awaits(&events);
    assert_eq!(awaits.len(), 1, "{awaits:?}");
    let since_ms = awaits[0]["since_ms"].clone();
    assert_eq!(
        awaits[0],
        serde_json::json!({
            "party": "runner", "reason": "no_network", "since_ms": since_ms,
            "message": {"text": "Waiting for the network.", "from": "runner"},
        })
    );
    let sent_at_ms = attempt_records(&events)[0].sent_at_ms.unwrap();
    assert!(since_ms.as_u64().unwrap() >= sent_at_ms);
    let requests = losing.requests.lock().unwrap();
    let connections: Vec<_> = requests.iter().map(|(connection, _)| *connection).collect();
    assert_eq!(connections, [1, 1, 2], "sent once more, when it could be");
    assert_eq!(requests[1].1, requests[2].1, "the bytes rendered at first");
}

#[tokio::test]
async fn a_request_lost_on_a_kept_connection_goes_out_once_when_the_network_is_back() {
    waits_out_an_outage(Does::SaysNothing, AttemptOutcome::NoStatus).await;
}

#[tokio::test]
async fn a_reply_cut_in_the_middle_is_asked_for_again_when_the_network_is_back() {
    waits_out_an_outage(Does::Cuts, AttemptOutcome::ChunkError).await;
}

/// The events as JSON, without the times in them.
fn without_times(events: &[NormalizedEvent]) -> Vec<serde_json::Value> {
    fn clear(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(members) => {
                for (name, member) in members {
                    if name.ends_with("_ms") && member.is_u64() {
                        *member = 0.into();
                    }
                    clear(member);
                }
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(clear),
            _ => {}
        }
    }
    events
        .iter()
        .map(|event| {
            let mut event = match event {
                NormalizedEvent::Control(control) => serde_json::to_value(control),
                NormalizedEvent::Display(display) => serde_json::to_value(display),
            }
            .unwrap();
            clear(&mut event);
            event
        })
        .collect()
}

/// A one-shot run never asks whether there is a network, so it shows the ordinary retry. A run that
/// asks and hears yes does exactly the same. The lost attempt's record is also the same when the
/// answer is no.
#[tokio::test]
async fn with_a_network_a_lost_connection_is_retried_as_without_the_question() {
    for how in [Does::SaysNothing, Does::Cuts] {
        let mut told = Vec::new();
        for (seal, asks) in [(ShutdownSeal::default(), 0), (chat(), 1)] {
            let there = Away::lasting(Duration::ZERO);
            let mut losing = Losing::new([how, Does::Answers], there).await;
            let waits = use_virtual_retry_waits(&mut losing.provider);
            told.push(without_times(&losing.whole_step(seal).await));
            assert_eq!(losing.asked(), asks, "{how:?}");
            let waits = waits.lock().unwrap();
            assert_eq!(waits.len(), 1, "{how:?}: {waits:?}");
            assert!((1.6..=2.4).contains(&waits[0].as_secs_f64()), "{waits:?}");
        }
        assert_eq!(told[0], told[1], "{how:?}");

        let losing = Losing::new([how, Does::Answers], Away::lasting(MINUTE)).await;
        let events = without_times(&losing.whole_step(chat()).await);
        let lost = |events: &[serde_json::Value]| {
            events
                .iter()
                .find(|event| event["type"] == "attempt_finished")
                .cloned()
                .expect("the lost attempt has a record")
        };
        assert_eq!(lost(&events), lost(&told[0]), "{how:?}");
    }
}

/// Nobody is asked for a one-shot run, for a model server at home, or after an answer with a
/// status, and the retry goes out after its ordinary delay.
#[tokio::test]
async fn nobody_is_asked_for_one_shots_local_servers_and_refusals() {
    for case in ["one_shot", "local", "refused"] {
        let how = match case {
            "refused" => Does::Refuses,
            _ => Does::SaysNothing,
        };
        let mut losing = Losing::new([how, Does::Answers], Away::new(None)).await;
        let mut seal = chat();
        match case {
            "one_shot" => seal = ShutdownSeal::default(),
            "local" => {
                let frozen = Arc::make_mut(&mut losing.provider.frozen);
                let url = frozen.base_url.as_mut().unwrap();
                *url = url.replace("api.anthropic.com", "127.0.0.1");
            }
            _ => {}
        }
        let waits = use_virtual_retry_waits(&mut losing.provider);
        let events = losing.whole_step(seal).await;
        assert_eq!(outcomes(&events).len(), 2, "{case}");
        assert_eq!(losing.asked(), 0, "{case}");
        assert_eq!(waits.lock().unwrap().len(), 1, "{case}");
        assert_eq!(awaits(&events)[0]["reason"], "provider_retry", "{case}");
    }
}

#[tokio::test]
async fn a_cancel_ends_the_wait_after_a_lost_connection_at_once() {
    let losing = Losing::new([Does::SaysNothing], Away::new(None)).await;
    let cancel = CancellationToken::new();
    let mut step = losing.step(chat(), cancel.clone()).await;
    assert_eq!(step.waits().await.1, 1, "the lost attempt");
    {
        let live = step.progress.lock().unwrap();
        assert!(live.as_ref().unwrap().retry_awaits.is_some());
    }
    tokio::time::sleep(60 * MINUTE + Duration::from_secs(7)).await;
    assert!(step.events.try_recv().is_err(), "nothing happens meanwhile");
    let cancelled = Instant::now();
    cancel.cancel();
    let progress = step.progress.clone();
    let events = step.ended().await;
    assert_eq!(Instant::now(), cancelled, "the cancel is heard at once");
    assert!(attempt_records(&events).is_empty());
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    let live = progress.lock().unwrap();
    assert!(live.as_ref().unwrap().retry_awaits.is_none());
    assert_eq!(losing.requests.lock().unwrap().len(), 1);
}

/// The lost attempt is over and its record handed to the run, so a restart can take the step back
/// as one that sent nothing. A network that comes back afterwards sends nothing any more.
#[tokio::test]
async fn a_restart_takes_the_step_back_after_a_lost_connection() {
    let network = Away {
        sends_afterwards: false,
        ..Away::lasting(10 * MINUTE)
    };
    let losing = Losing::new([Does::SaysNothing, Does::Answers], network).await;
    let seal = chat();
    let mut step = losing.step(seal.clone(), Default::default()).await;
    assert_eq!(step.waits().await.1, 1, "the lost attempt");
    let asked = Instant::now();
    seal.take_back_unsent().await;
    assert_eq!(Instant::now(), asked, "nothing has to end first");
    tokio::time::sleep(11 * MINUTE).await;
    while let Ok(event) = step.events.try_recv() {
        assert!(attempt_records(&[event]).is_empty());
    }
    assert_eq!(losing.requests.lock().unwrap().len(), 1);
}

/// Every way to lose a connection is asked for, and nothing else. The wait spends none of the time
/// that a step may spend on retries.
#[tokio::test(start_paused = true)]
async fn only_a_lost_connection_waits_and_the_wait_spends_no_retry_time() {
    let lost = |outcome| AttemptFailure::transport(transport_error("lost"), outcome);
    let refused = || {
        let mut refused = lost(AttemptOutcome::ConnectFailed);
        refused.error.provider_code = Some("tls_untrusted".into());
        refused
    };
    let told_when = || {
        let mut told = lost(AttemptOutcome::ChunkError);
        told.error.retry_after_secs = Some(3.0);
        told
    };
    let cases = [
        (lost(AttemptOutcome::NoStatus), true),
        (lost(AttemptOutcome::HeaderTimeout), true),
        (lost(AttemptOutcome::ChunkError), true),
        (lost(AttemptOutcome::EofBeforeCompletion), true),
        (lost(AttemptOutcome::IdleTimeout), true),
        (lost(AttemptOutcome::SocketSilent), true),
        (lost(AttemptOutcome::ConnectFailed), true),
        (refused(), false),
        (told_when(), false),
        (lost(AttemptOutcome::ContentTimeout), false),
        (AttemptFailure::http(transport_error("500"), false), false),
        (AttemptFailure::control(transport_error("busy")), false),
        (
            AttemptFailure::decode(transport_error("odd"), AttemptOutcome::DecodeError),
            false,
        ),
    ];
    let request = PreparedHttpRequest::from(HttpRequest {
        method: HttpMethod::Post,
        url: "https://api.anthropic.com/v1/messages".into(),
        headers: Vec::new(),
        body: Vec::new(),
    });
    let shutdown = chat();
    let seal = StepSeal {
        seal: Some(&shutdown),
        ..crate::transport::attempt_trace_cases::seal()
    };
    let (cancel, clock) = (CancellationToken::new(), RetryClock::default());
    let (tx, _rx) = mpsc::channel(8);
    let backoff = Backoff {
        seal: &seal,
        cancel: &cancel,
        tx: &tx,
        clock: &clock,
    };
    let delay = Duration::from_secs(4);
    for (failure, waits) in cases {
        let started = Instant::now();
        let dials = Arc::new(AtomicUsize::new(0));
        let mut client = build_provider_http_client();
        client.network = Arc::new(Network::new(
            Reachable {
                provider_at: None,
                others_at: Some(started + MINUTE),
                back: Arc::new(|| {}),
                dials: Arc::clone(&dials),
            },
            no_proxy(),
        ));
        let spent = NetworkRetry::new(&client)
            .wait_to_resend(&backoff, &request, &failure, &Default::default(), delay)
            .await;
        let (expected, passed) = match waits {
            true => (Duration::ZERO, MINUTE),
            false => (delay, delay),
        };
        assert_eq!(spent, Some(expected), "{failure:?}");
        assert_eq!(started.elapsed(), passed, "{failure:?}");
        assert_eq!(dials.load(Ordering::SeqCst) > 0, waits, "{failure:?}");
    }
}

/// A network that is away for a while.
struct AwayBetween(Instant, Instant);

#[async_trait::async_trait]
impl Dial for AwayBetween {
    async fn connects(&self, _: &str, _: u16) -> bool {
        !(self.0..self.1).contains(&Instant::now())
    }
}

/// A step may have tried to reach its provider for a long time already when the network goes away.
/// Once it's back, the provider gets the whole time again, with short pauses first, whether the
/// request before couldn't connect or lost its connection.
#[tokio::test(start_paused = true)]
async fn a_provider_out_of_reach_after_the_wait_gets_the_whole_time_again() {
    use crate::attempt_policy::BASE_RETRY_DELAY;
    let request = PreparedHttpRequest::from(HttpRequest {
        method: HttpMethod::Post,
        url: "https://api.anthropic.com/v1/messages".into(),
        headers: Vec::new(),
        body: Vec::new(),
    });
    for lost in [false, true] {
        let started = Instant::now();
        let (gone, back) = (started + 20 * MINUTE, started + 40 * MINUTE);
        let mut client = build_provider_http_client();
        client.network = Arc::new(Network::new(AwayBetween(gone, back), no_proxy()));
        let shutdown = chat();
        let seal = StepSeal {
            seal: Some(&shutdown),
            ..crate::transport::attempt_trace_cases::seal()
        };
        let (cancel, clock) = (CancellationToken::new(), RetryClock::default());
        // Nobody reads what the display is told; there is room for all of it.
        let (tx, _rx) = mpsc::channel(1000);
        let backoff = Backoff {
            seal: &seal,
            cancel: &cancel,
            tx: &tx,
            clock: &clock,
        };
        let mut retry = NetworkRetry::new(&client);
        let mut last = started;
        while Instant::now() < gone {
            last = Instant::now();
            let unreachable = transport_error("unreachable");
            let goes_on = retry.wait(&backoff, &request, clock.mark(), unreachable, 2);
            assert!(goes_on.await.unwrap());
        }
        assert!(last.elapsed() > 4 * BASE_RETRY_DELAY, "the pauses grew");

        if lost {
            retry.observe_recovery(&request);
            let failure =
                AttemptFailure::transport(transport_error("lost"), AttemptOutcome::NoStatus);
            let waited = retry
                .wait_to_resend(&backoff, &request, &failure, &Default::default(), MINUTE)
                .await;
            assert_eq!(waited, Some(Duration::ZERO));
        } else {
            let unreachable = transport_error("unreachable");
            let goes_on = retry.wait(&backoff, &request, clock.mark(), unreachable, 2);
            assert!(goes_on.await.unwrap());
        }
        assert!(Instant::now() >= back, "lost: {lost}");

        let again = Instant::now();
        let mut pauses = Vec::new();
        loop {
            let paused = Instant::now();
            let unreachable = transport_error("unreachable");
            let goes_on = retry
                .wait(&backoff, &request, clock.mark(), unreachable, 2)
                .await;
            pauses.push(paused.elapsed());
            if goes_on.is_err() {
                break;
            }
        }
        assert!(pauses[0] < 2 * BASE_RETRY_DELAY, "lost: {lost}, {pauses:?}");
        assert!(again.elapsed() >= 30 * MINUTE, "lost: {lost}");
    }
}

/// A provider that takes a request and hangs may bill it, so the request goes out once more and no
/// more often.
#[tokio::test]
async fn a_request_without_an_answer_for_five_minutes_goes_out_once_more() {
    let silences = [
        (Does::Hangs, AttemptOutcome::HeaderTimeout),
        (Does::HangsAfterTheHead, AttemptOutcome::IdleTimeout),
    ];
    for (hangs, silent) in silences {
        for answers in [true, false] {
            let second = if answers { Does::Answers } else { hangs };
            let network = AfterHangs::new(2, Duration::ZERO);
            let asked = Arc::clone(&network.away.asked);
            let mut losing = Losing::over([hangs, second], network, asked).await;
            let waits = use_virtual_retry_waits(&mut losing.provider);
            let step = losing.step(chat(), Default::default()).await;
            let events = step.ended().await;
            let second = if answers {
                AttemptOutcome::Complete
            } else {
                silent.clone()
            };
            assert_eq!(outcomes(&events), [silent.clone(), second], "{hangs:?}");
            let requests = losing.requests.lock().unwrap();
            assert_eq!(requests.len(), 2, "{hangs:?}");
            assert_eq!(requests[0].1, requests[1].1, "the same bytes");
            assert_eq!(waits.lock().unwrap().len(), 1, "{hangs:?}");
            let error = terminal_error_if_any(&events);
            assert_eq!(error.is_none(), answers, "{hangs:?}: {error:?}");
        }
    }
}

/// Behind a proxy on this computer, a request stays silent when the network goes away. A second
/// silence ends the step only while there is a network.
#[tokio::test]
async fn a_second_silence_without_a_network_waits_for_one() {
    let outage = 31 * MINUTE;
    let network = AfterHangs::new(1, outage);
    let asked = Arc::clone(&network.away.asked);
    let script = [Does::Hangs, Does::Hangs, Does::Answers];
    let losing = Losing::over(script, network, asked).await;
    let events = losing.whole_step(chat()).await;
    let silent = AttemptOutcome::HeaderTimeout;
    assert_eq!(
        outcomes(&events),
        [silent.clone(), silent, AttemptOutcome::Complete]
    );
    let reasons: Vec<_> = awaits(&events)
        .iter()
        .map(|wait| wait["reason"].clone())
        .collect();
    assert_eq!(reasons, ["provider_retry", "no_network"]);
    assert_eq!(losing.requests.lock().unwrap().len(), 3);
}
