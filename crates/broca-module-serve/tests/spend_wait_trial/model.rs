use serde_json::{json, Value};
use std::io;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

pub(super) const KEY: &str = "fixture-not-an-api-secret";
pub(super) const MODEL: &str = "trial-chat";
pub(super) const INPUT_NANOS: u64 = 1000;
pub(super) const OUTPUT_NANOS: u64 = 2000;
pub(super) const TOOL: &str = "spend_wait_trial_tool";

#[derive(Clone, Copy, Debug)]
pub(super) enum Reply {
    Text,
    Tool,
    LargeTool,
}

#[derive(Default)]
struct Book {
    requests: Vec<Option<String>>,
    replies: std::collections::VecDeque<Reply>,
    billed: u64,
}

pub(super) struct Model {
    pub url: String,
    book: Arc<Mutex<Book>>,
    server: JoinHandle<()>,
}

impl Model {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let book = Arc::new(Mutex::new(Book::default()));
        let shared = book.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                answer(socket, &shared).await.unwrap();
            }
        });
        Self { url, book, server }
    }

    pub(super) fn script(&self, replies: impl IntoIterator<Item = Reply>) {
        self.book.lock().unwrap().replies.extend(replies);
    }

    pub(super) fn count(&self) -> usize {
        self.book.lock().unwrap().requests.len()
    }

    pub(super) fn credentials(&self) -> Vec<Option<String>> {
        self.book.lock().unwrap().requests.clone()
    }

    pub(super) fn billed_nanos(&self) -> u64 {
        self.book.lock().unwrap().billed
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn answer(socket: TcpStream, book: &Mutex<Book>) -> io::Result<()> {
    let mut socket = BufReader::new(socket);
    let mut first = String::new();
    if socket.read_line(&mut first).await? == 0 {
        return Ok(());
    }
    let mut length = 0;
    let mut credential = None;
    loop {
        let mut line = String::new();
        if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().unwrap();
            } else if name.eq_ignore_ascii_case("authorization") {
                credential = value.trim().split_once(' ').and_then(|(scheme, token)| {
                    (scheme.eq_ignore_ascii_case("bearer")
                        && (token == KEY || super::key_trial::KEYS.contains(&token)))
                    .then(|| token.to_owned())
                });
            }
        }
    }
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await?;
    let request: Value = serde_json::from_slice(&body).unwrap_or_default();
    let response = {
        let mut book = book.lock().unwrap();
        let recognized_key = credential.is_some();
        book.requests.push(credential);
        let sequence = book.requests.len();
        if first.starts_with("POST /v1/chat/completions ")
            && recognized_key
            && request["model"] == MODEL
        {
            book.replies.pop_front().map(|reply| {
                let input = if matches!(reply, Reply::LargeTool) {
                    10_000
                } else {
                    20 + sequence as u64
                };
                let output = 5;
                book.billed += input * INPUT_NANOS + output * OUTPUT_NANOS;
                stream(sequence, reply, input, output)
            })
        } else {
            None
        }
    };
    let (status, content_type, response) = match response {
        Some(body) => ("200 OK", "text/event-stream", body),
        None => (
            "400 Bad Request",
            "application/json",
            json!({"error":{"message":"unexpected model request or missing fixture API key"}})
                .to_string(),
        ),
    };
    let wire = format!("HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len());
    socket.get_mut().write_all(wire.as_bytes()).await?;
    socket.get_mut().shutdown().await
}

fn stream(sequence: usize, reply: Reply, input: u64, output: u64) -> String {
    let id = format!("trial-model-{sequence}");
    let chunk = |delta: Value, finish: Option<&str>| {
        json!({"id":id,"object":"chat.completion.chunk","model":MODEL,
            "choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    };
    let (delta, finish) = match reply {
        Reply::Text => (json!({"content":"Trial answer."}), "stop"),
        Reply::Tool | Reply::LargeTool => (
            json!({"tool_calls":[{"index":0,"id":"trial-call","type":"function",
            "function":{"name":TOOL,"arguments":"{}"}}]}),
            "tool_calls",
        ),
    };
    let events = [
        chunk(json!({"role":"assistant"}), None),
        chunk(delta, None),
        chunk(json!({}), Some(finish)),
        json!({"id":id,"object":"chat.completion.chunk","choices":[],"usage":{
            "prompt_tokens":input,"completion_tokens":output,"total_tokens":input+output}}),
    ];
    let mut body = String::new();
    for event in events {
        body.push_str(&format!("data: {event}\n\n"));
    }
    body.push_str("data: [DONE]\n\n");
    body
}
