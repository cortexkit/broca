use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};

const PROVIDER: &str = "openai-platform";
pub(super) const MODEL: &str = "gpt-6.3-astra";
const SESSION: &str = "openai-platform-jpegs";
const MIME: &str = "image/jpeg";

pub(super) fn catalog_row(loopback_url: &str) -> Value {
    json!({
        "existence": "present",
        "wire.npm": {"from":"provider", "value":"@ai-sdk/openai"},
        "wire.api": {"from":"provider", "value":loopback_url},
        "capability.attachment": true,
        "capability.input_modalities": ["text", "image"],
        "limit.context": 1050000,
        "limit.output": 128000,
    })
}

#[derive(Default)]
pub(super) struct ResponsesFixture {
    requests: Vec<(String, Value)>,
}

impl ResponsesFixture {
    pub(super) fn answer(&mut self, headers: &str, body: &[u8]) -> Vec<u8> {
        self.requests.push((
            headers.lines().next().unwrap().to_owned(),
            serde_json::from_slice(body).unwrap(),
        ));
        let id = format!("resp_fixture_{}", self.requests.len());
        let text = "Synthetic answer.";
        let item = json!({
            "id": format!("msg_{id}"), "type":"message", "role":"assistant", "status":"completed",
            "content":[{"type":"output_text", "text":text, "annotations":[]}],
        });
        let events = [
            json!({"type":"response.output_item.added", "output_index":0,
                "item":{"id":item["id"], "type":"message", "role":"assistant", "content":[]}}),
            json!({"type":"response.output_text.delta", "output_index":0, "content_index":0, "delta":text}),
            json!({"type":"response.output_text.done", "output_index":0, "content_index":0, "text":text}),
            json!({"type":"response.output_item.done", "output_index":0, "item":item}),
            json!({"type":"response.completed", "response":{"id":id, "status":"completed", "model":MODEL,
                "output":[item], "usage":{"input_tokens":8, "output_tokens":3}}}),
        ];
        events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>()
            .into_bytes()
    }
}

// One grayscale pixel. A JPEG comment makes each upload distinct without changing the pixels.
fn jpeg(index: u8) -> Vec<u8> {
    let bytes = STANDARD.decode(concat!(
        "/9j/4AAQSkZJRgABAQAAYABgAAD/wAALCAABAAEBAREA/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL",
        "/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRol",
        "JicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWm",
        "p6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/9sAQwACAgICAgIDAgID",
        "BQMDAwUGBQUFBQYIBgYGBgYICggICAgICAoKCgoKCgoKDAwMDAwMDg4ODg4PDw8PDw8PDw8P/90ABAAB/9oACAEBAAA/AP3Er//Z",
    )).unwrap();
    // Leave the JFIF header immediately after the start-of-image marker.
    const JFIF_END: usize = 20;
    [
        &bytes[..JFIF_END],
        &[0xff, 0xfe, 0, 3, index],
        &bytes[JFIF_END..],
    ]
    .concat()
}

async fn request(rig: &Rig, method: &str, params: Value) -> Value {
    rig.expect_ok(
        SESSION,
        method,
        rig.raw_request(SESSION, method, params).await,
    )
    .await
}

async fn upload(rig: &Rig, bytes: &[u8]) -> String {
    let sha256 = broca_fetch_plan::plan::sha256_hex(bytes);
    let began = request(
        rig,
        "session.upload_begin",
        json!({
            "mime":MIME, "bytes":bytes.len(), "sha256":sha256,
        }),
    )
    .await;
    let id = began["upload_id"].as_str().expect("upload id");
    let appended = request(
        rig,
        "session.upload_append",
        json!({
            "upload_id":id, "offset":0, "data":STANDARD.encode(bytes),
        }),
    )
    .await;
    assert_eq!(appended["received"], bytes.len());
    let committed = request(rig, "session.upload_commit", json!({"upload_id":id})).await;
    assert_eq!(
        committed,
        json!({
            "state":"committed", "mime":MIME, "bytes":bytes.len(), "sha256":sha256,
        })
    );
    id.to_owned()
}

async fn assert_completed(rig: &Rig, run_id: &str) {
    let frames = rig.finished_run(SESSION, run_id).await;
    assert!(
        frames
            .iter()
            .any(|frame| matches!(&frame.record, Record::RunEnd(end)
        if end.run_id == run_id && end.reason == broca_protocol::RunFinishReason::Completed)),
        "{run_id} did not complete successfully\n{}",
        rig.log_diagnostics(SESSION)
    );
}

fn image_parts(body: &Value) -> Vec<&Value> {
    body["input"]
        .as_array()
        .expect("Responses input")
        .iter()
        .filter_map(|item| item["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "input_image")
        .collect()
}

/// The turn of an accepted message. A message that the chat can't start at that very moment is
/// answered as waiting, which also happens right after the head shows the end of the turn before it.
/// Then its status names the turn a moment later.
async fn run_of(rig: &Rig, send_id: &str, sent: &Value) -> String {
    let named = |reply: &Value| reply["run_id"].as_str().map(str::to_owned);
    broca_test_support::wait_until("the accepted message starts its turn", || async {
        if let Some(run) = named(sent) {
            return Ok(run);
        }
        let status = request(rig, "session.send_status", json!({ "send_id": send_id })).await;
        named(&status).ok_or_else(|| status.to_string())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nine_jpegs_reach_responses_on_an_openai_platform_idle_start() {
    let Some(rig) = Rig::start_configured(json!({}), ROUTING, None, |_, vault, upstream| {
        vault.openai_apikey_provider_id = Some(PROVIDER);
        *upstream.responses.lock().unwrap() = Some(ResponsesFixture::default());
    })
    .await
    else {
        return;
    };

    let platform = json!({"provider":PROVIDER, "model":MODEL});
    // Start on the catalog model through the platform account so the completed head can quote
    // JPEG support. The follow-up names the platform handle, not the catalog provider.
    let first = rig
        .expect_ok(
            SESSION,
            "text turn",
            rig.raw_send(
                SESSION,
                "text-turn",
                json!({
                    "prompt":"First, just say hello.", "delivery":["idle_start"],
                    "model":{"provider":"openai", "model":MODEL}, "account_route":platform,
                }),
            )
            .await,
        )
        .await;
    let first_run = run_of(&rig, "text-turn", &first).await;
    assert_completed(&rig, &first_run).await;
    assert!(rig.routing.requests.lock().unwrap().iter().any(|request| {
        request["method"] == "route.account_for"
            && request["params"]["provider"] == PROVIDER
            && request["params"]["model"] == MODEL
    }));
    {
        let capture = rig.upstream.responses.lock().unwrap();
        let [(line, body)] = capture.as_ref().unwrap().requests.as_slice() else {
            panic!("expected one Responses request for the text turn");
        };
        assert!(line.starts_with("POST /responses "), "{line}");
        assert_eq!(body["model"], MODEL);
        assert!(image_parts(body).is_empty());
    }

    let head = broca_test_support::wait_until(
        "completed text turn is visible in session.head",
        || async {
            let head = request(&rig, "session.head", json!({})).await;
            if head["last_run_state"]["run_id"] == first_run
                && head["last_run_state"]["state"] == "completed"
            {
                Ok(head)
            } else {
                Err(head.to_string())
            }
        },
    )
    .await;
    assert_eq!(head["model"]["model"], MODEL);
    assert_eq!(head["input"]["attachments"], "yes", "{head}");
    assert!(
        head["input"]["mime_types"]
            .as_array()
            .unwrap()
            .contains(&json!(MIME)),
        "{head}"
    );

    let images: Vec<_> = (0..9).map(jpeg).collect();
    let mut ids = Vec::new();
    for bytes in &images {
        ids.push(upload(&rig, bytes).await);
    }
    let content: Vec<_> = ids
        .iter()
        .map(|id| json!({"type":"upload", "upload_id":id}))
        .collect();
    let sent = rig
        .expect_ok(
            SESSION,
            "idle_start with nine JPEGs advertised by session.head",
            rig.raw_send_once(
                SESSION,
                "jpeg-turn",
                json!({
                    "prompt":"Compare these nine images.", "model":platform, "delivery":["idle_start"],
                    "content":content,
                }),
            )
            .await,
        )
        .await;
    let run = run_of(&rig, "jpeg-turn", &sent).await;
    assert_ne!(run, first_run);
    assert_completed(&rig, &run).await;

    let capture = rig.upstream.responses.lock().unwrap();
    let [_, (line, body)] = capture.as_ref().unwrap().requests.as_slice() else {
        panic!("expected one Responses request per turn");
    };
    assert!(line.starts_with("POST /responses "), "{line}");
    assert_eq!(body["model"], MODEL);
    let parts = image_parts(body);
    assert_eq!(parts.len(), images.len());
    for (part, bytes) in parts.into_iter().zip(&images) {
        assert_eq!(
            *part,
            json!({
                "type":"input_image", "image_url":format!("data:{MIME};base64,{}", STANDARD.encode(bytes)),
            })
        );
    }
    let wire = body.to_string();
    let rig_dir = rig.root.file_name().unwrap().to_str().unwrap();
    for local_reference in [rig_dir, "file://", "media-uploads", "media-durable"]
        .into_iter()
        .chain(ids.iter().map(String::as_str))
    {
        assert!(
            !wire.contains(local_reference),
            "local reference leaked: {local_reference}"
        );
    }
    assert_eq!(
        rig.upstream.authorized_as.lock().unwrap().as_slice(),
        ["apikey:openai"; 2]
    );
}
