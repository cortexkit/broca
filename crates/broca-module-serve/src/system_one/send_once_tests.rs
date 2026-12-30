//! What the three decision-model clients make of the same provider: each asks it once, and says
//! alike whether the call may have cost money.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broca_core::provider::BeforeAttempt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::classify::{error_spend, map_reply, reply_spend, FrozenRow};
use super::credential::{CredentialError, CredentialSource, NoCredential};
use super::openai_decisions::{OpenAiDecisions, MODEL};
use super::send_once::{Sender, FAILED, TIMED_OUT};
use super::typesafe::TypeSafe;
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::{ClassifierProvider, ModelPin, ProviderReply};
use crate::llm_tools::spend::ItemSpend;

/// Each client for the provider at `base`, with a request it accepts: TypeSafe, OpenAI Decisions
/// and Workers AI.
pub(super) fn clients(
    base: &str,
    credential: Arc<dyn CredentialSource>,
    limit: Duration,
) -> [(Arc<dyn ClassifierProvider>, String); 3] {
    let base = Some(base);
    let decision = serde_json::json!({"model": MODEL, "state": "evidence",
        "questions": {"q": {"type": "noul", "instructions": "Is it true?"}}});
    [
        (
            Arc::new(TypeSafe::new(base, credential.clone(), limit).unwrap()),
            "{}".to_owned(),
        ),
        (
            Arc::new(OpenAiDecisions::new(base, credential.clone(), limit).unwrap()),
            decision.to_string(),
        ),
        (
            Arc::new(WorkersAi::new(base, CLEF_MODEL_PATH, credential, limit).unwrap()),
            "{}".to_owned(),
        ),
    ]
}

/// Reads one whole request, so that closing the connection afterwards is no reset.
async fn read_request(stream: &mut TcpStream) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
    }
    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
    let length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(0, |length| length.trim().parse().unwrap());
    stream.read_exact(&mut vec![0; length]).await.unwrap();
}

/// A provider that answers each request with the bytes `answer`, and then closes the connection
/// or, with `hangs`, leaves it open. Its base URL, and how many requests it read.
async fn provider(answer: &'static str, hangs: bool) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let asked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let count = Arc::clone(&count);
            tokio::spawn(async move {
                read_request(&mut stream).await;
                count.fetch_add(1, Ordering::SeqCst);
                stream.write_all(answer.as_bytes()).await.unwrap();
                if hangs {
                    std::future::pending::<()>().await;
                }
            });
        }
    });
    (base, asked)
}

/// A reply in one line: how it ended, and the wait that the provider asked for.
fn told(reply: &ProviderReply) -> String {
    match reply {
        ProviderReply::Withheld(message) => format!("withheld: {message}"),
        ProviderReply::Unconnected(message) => format!("unconnected: {message}"),
        ProviderReply::Transport(message) => format!("no answer: {message}"),
        ProviderReply::AttributedAnswer { body, .. } => {
            format!("answer: {}", String::from_utf8_lossy(body))
        }
        ProviderReply::Status {
            status,
            retry_after_ms,
        } => format!("HTTP {status}, wait {retry_after_ms:?}"),
        ProviderReply::WorkersAiError {
            status,
            code,
            retry_after_ms,
            ..
        } => format!("HTTP {status}, code {code:?}, wait {retry_after_ms:?}"),
        ProviderReply::ClassifiedError { error, .. } => {
            format!("{}, wait {:?}", error.code, error.retry_after_ms)
        }
        other => format!("{other:?}"),
    }
}

/// Everything that a provider can do to a request, for each client. No failure is tried again.
#[tokio::test]
async fn every_client_judges_the_same_failure_alike() {
    struct Case {
        what: &'static str,
        answer: &'static str,
        hangs: bool,
        spend: ItemSpend,
        told: [&'static str; 3],
    }
    let limited = "no answer: no reply within 1000 ms";
    let failed = "no answer: the request failed in transport";
    let cases = [
        Case {
            what: "never answers",
            answer: "",
            hangs: true,
            spend: ItemSpend::Unknown,
            told: [limited; 3],
        },
        Case {
            what: "stops in the middle of its answer",
            answer: "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n{",
            hangs: true,
            spend: ItemSpend::Unknown,
            told: [limited; 3],
        },
        Case {
            what: "hangs up without an answer",
            answer: "",
            hangs: false,
            spend: ItemSpend::Unknown,
            told: [failed; 3],
        },
        Case {
            what: "hangs up in the middle of its answer",
            answer: "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n{",
            hangs: false,
            spend: ItemSpend::Unknown,
            told: [failed; 3],
        },
        Case {
            what: "answers with something that is no decision",
            answer: "HTTP/1.1 200 OK\r\ncontent-length: 1\r\nconnection: close\r\n\r\n{",
            hangs: false,
            spend: ItemSpend::Unknown,
            told: [
                "answer: {",
                "openai_decisions_unmappable_answer, wait None",
                "HTTP 200, code None, wait None",
            ],
        },
        Case {
            what: "asks for a wait in seconds",
            answer: "HTTP/1.1 429 Too Many Requests\r\nretry-after: 7\r\ncontent-length: 2\r\n\
                     connection: close\r\n\r\n{}",
            hangs: false,
            spend: ItemSpend::Nothing,
            told: [
                "HTTP 429, wait Some(7000)",
                "rate_limited, wait Some(7000)",
                "HTTP 429, code None, wait Some(7000)",
            ],
        },
        Case {
            what: "asks for a wait until a time, which only OpenAI documents",
            answer: "HTTP/1.1 429 Too Many Requests\r\n\
                     retry-after: Thu, 01 Jan 1970 00:00:00 GMT\r\ncontent-length: 2\r\n\
                     connection: close\r\n\r\n{}",
            hangs: false,
            spend: ItemSpend::Nothing,
            told: [
                "HTTP 429, wait None",
                "rate_limited, wait Some(0)",
                "HTTP 429, code None, wait None",
            ],
        },
    ];
    for case in cases {
        let (base, asked) = provider(case.answer, case.hangs).await;
        let clients = clients(&base, Arc::new(NoCredential), Duration::from_secs(1));
        for (at, ((client, request), expected)) in clients.into_iter().zip(case.told).enumerate() {
            let reply = client.call(request).await;
            assert_eq!(told(&reply), expected, "{} for client {at}", case.what);
            assert_eq!(reply_spend(&reply), case.spend, "{}", case.what);
            assert_eq!(asked.load(Ordering::SeqCst), at + 1, "{}", case.what);
        }
    }
}

/// A provider bills an answer that broca can't use, so each client's failure keeps the reported
/// usage. One that reports none leaves the cost unknown. The body is an answer for all three: the
/// Workers AI envelope around it, and the same members at its top for the others.
#[tokio::test]
async fn an_unusable_answer_costs_what_its_usage_says() {
    let frozen = FrozenRow {
        input_rate_nanos: Some(1_000_000_000),
        ..FrozenRow::default()
    };
    for (answer, tokens, spend) in [
        (
            concat!(
                "HTTP/1.1 200 OK\r\ncontent-length: 107\r\nconnection: close\r\n\r\n",
                r#"{"success":true,"result":{"answers":[],"usage":{"input_tokens":7}},"#,
                r#""answers":[],"usage":{"input_tokens":7}}"#,
            ),
            Some(7),
            ItemSpend::Measured(7_000),
        ),
        (
            concat!(
                "HTTP/1.1 200 OK\r\ncontent-length: 53\r\nconnection: close\r\n\r\n",
                r#"{"success":true,"result":{"answers":[]},"answers":[]}"#,
            ),
            None,
            ItemSpend::Unknown,
        ),
    ] {
        let (base, _) = provider(answer, false).await;
        for (client, request) in clients(&base, Arc::new(NoCredential), Duration::from_secs(30)) {
            let reply = client.call(request).await;
            let pin = ModelPin::jev(client);
            let (cost, reported) = error_spend(&reply, &pin, &frozen);
            assert_eq!(cost, spend, "{}", told(&reply));
            assert_eq!(reported.and_then(|r| r.usage.input_tokens), tokens);
            assert!(map_reply(reply, &pin).is_err());
        }
    }
}

/// Without a connection nothing left this computer, so the call cost nothing.
#[tokio::test]
async fn a_refused_connection_cost_nothing() {
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", closed.local_addr().unwrap());
    drop(closed);
    for (client, request) in clients(&base, Arc::new(NoCredential), Duration::from_secs(30)) {
        let reply = client.call(request).await;
        assert_eq!(told(&reply), "unconnected: the connection failed");
        assert_eq!(reply_spend(&reply), ItemSpend::Nothing);
    }
}

/// Notes when it is asked for a credential and whether a request may leave, which it refuses.
#[derive(Clone, Default)]
struct Asked(Arc<Mutex<Vec<&'static str>>>);

#[async_trait]
impl CredentialSource for Asked {
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        tokio::task::yield_now().await;
        self.0.lock().unwrap().push("credential");
        Ok(None)
    }
}

#[async_trait]
impl BeforeAttempt for Asked {
    async fn check(&self) -> Result<(), broca_protocol::ProviderError> {
        self.0.lock().unwrap().push("check");
        let refusal = serde_json::json!({"class": "transient", "message": "held back"});
        Err(serde_json::from_value(refusal).unwrap())
    }
}

/// The check is asked last, after the credential, which can take long to read. When it says no,
/// the provider hears nothing.
#[tokio::test]
async fn a_request_held_back_after_the_credential_was_read_is_not_sent() {
    let (base, sent) = provider("", false).await;
    let asked = Asked::default();
    for (client, request) in clients(&base, Arc::new(asked.clone()), Duration::from_secs(30)) {
        let client = client.with_send_check(Arc::new(asked.clone())).unwrap();
        let reply = client.call(request).await;
        assert_eq!(told(&reply), "withheld: held back");
        assert_eq!(reply_spend(&reply), ItemSpend::Nothing);
        assert_eq!(
            std::mem::take(&mut *asked.0.lock().unwrap()),
            ["credential", "check"]
        );
    }
    assert_eq!(sent.load(Ordering::SeqCst), 0);
}

/// A timeout of the connection's own, which ends a request before the whole answer's limit does,
/// is a failure that may have cost money too. The clients word it differently.
#[tokio::test]
async fn a_timeout_before_the_limit_may_have_cost_money() {
    let (base, _) = provider("", true).await;
    let http = broca_provider::build_provider_http_client();
    for timed_out in [TIMED_OUT, FAILED] {
        let sender = Sender {
            http: &http,
            limit: Duration::from_secs(30),
            retry_after: |_| None,
            timed_out,
        };
        let request = sender
            .post(base.parse().unwrap())
            .timeout(Duration::from_millis(100))
            .build();
        let Err(reply) = sender.send_once(request).await else {
            panic!("the provider never answers");
        };
        assert_eq!(told(&reply), format!("no answer: {timed_out}"));
        assert_eq!(reply_spend(&reply), ItemSpend::Unknown);
    }
}

/// A client that sends a request or reads its failure itself could leave out the check, or judge
/// the cost differently from the others.
#[test]
fn no_client_sends_or_judges_a_failure_itself() {
    for client in [
        include_str!("typesafe.rs"),
        include_str!("openai_decisions.rs"),
        include_str!("workers_ai.rs"),
    ] {
        assert!(client.contains(".send_once("));
        for own in ["is_connect", "is_timeout", ".execute(", ".send()"] {
            assert!(!client.contains(own), "{own}");
        }
    }
}
