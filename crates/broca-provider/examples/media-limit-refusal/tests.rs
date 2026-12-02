use std::{collections::HashSet, io::Read};

use super::*;
use broca_provider::{media_profile::ByteLimit, wire::AuthHandle};
use flate2::{read::ZlibDecoder, Crc};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn decode_pixel(png: &[u8]) -> [u8; 3] {
    assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
    let mut remaining = &png[8..];
    let mut chunks = Vec::new();
    let mut pixels = Vec::new();
    while !remaining.is_empty() {
        let length = u32::from_be_bytes(remaining[..4].try_into().unwrap()) as usize;
        let kind: [u8; 4] = remaining[4..8].try_into().unwrap();
        let mut crc = Crc::new();
        crc.update(&remaining[4..8 + length]);
        assert_eq!(
            &remaining[8 + length..12 + length],
            &crc.sum().to_be_bytes()
        );
        let data = &remaining[8..8 + length];
        match &kind {
            b"IHDR" => assert_eq!(data, [0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]),
            b"IDAT" => {
                ZlibDecoder::new(data).read_to_end(&mut pixels).unwrap();
            }
            b"IEND" => assert!(data.is_empty()),
            _ => assert!(kind[0].is_ascii_lowercase(), "unknown critical chunk"),
        }
        chunks.push(kind);
        remaining = &remaining[12 + length..];
    }
    assert_eq!(&chunks[..2], &[*b"IHDR", *b"IDAT"]);
    assert_eq!(chunks.last(), Some(b"IEND"));
    assert_eq!(pixels.len(), 4);
    assert_eq!(pixels[0], 0);
    pixels[1..].try_into().unwrap()
}

#[test]
fn count_case_generates_distinct_valid_tiny_png_pixels() {
    let route = Route::parse("gemini").unwrap();
    let profile = frozen(&route, "gemini-3.8-flash").media.unwrap();
    let images = imagery::count(&profile, None).unwrap();
    assert_eq!(images.len(), 3_001);
    let mut pixels = HashSet::new();
    for png in images {
        assert!(png.len() < 80);
        assert!(pixels.insert(decode_pixel(&png)), "duplicate RGB pixel");
    }
}

#[test]
fn byte_case_lands_just_above_target_with_fewest_under_limit() {
    let route = Route::parse("anthropic_messages").unwrap();
    let mut profile = frozen(&route, "claude-haiku-5-5").media.unwrap();
    let target = 2_800_000;
    for limit in [ByteLimit::Encoded(1_200_004), ByteLimit::Decoded(900_001)] {
        profile.image.max_item_bytes = Some(limit);
        profile.request_cap_bytes = target;
        let images = imagery::bytes(&profile, None).unwrap();
        assert_eq!(images.len(), 3); // Two images can total at most 2,400,000 encoded bytes.
        let mut pixels = HashSet::new();
        let mut total = 0;
        for png in images {
            assert!(pixels.insert(decode_pixel(&png)));
            let encoded = STANDARD.encode(&png).len() as u64;
            match limit {
                ByteLimit::Encoded(limit) => assert!(encoded < limit),
                ByteLimit::Decoded(limit) => assert!((png.len() as u64) < limit),
            }
            total += encoded;
        }
        assert_eq!(total, target + 4);
    }
}

#[test]
fn production_renderers_keep_all_probe_images_and_caps() {
    for (name, model, content, field, limit) in [
        (
            "anthropic_messages",
            "claude-haiku-5-5",
            "/messages/0/content",
            "/max_tokens",
            1,
        ),
        (
            "openai_responses",
            "gpt-6-luna",
            "/input/0/content",
            "/max_output_tokens",
            16,
        ),
        (
            "openai_responses_chatgpt",
            "gpt-6-luna",
            "/input/0/content",
            "/max_output_tokens",
            16,
        ),
        (
            "gemini",
            "gemini-3.8-flash",
            "/contents/0/parts",
            "/generationConfig/maxOutputTokens",
            1,
        ),
        (
            "openai_chat",
            "gpt-6-luna",
            "/messages/0/content",
            "/max_completion_tokens",
            1,
        ),
    ] {
        let route = Route::parse(name).unwrap();
        let family = wire_family(route.family).unwrap();
        let mut config = frozen(&route, model);
        config.media.as_mut().unwrap().image.max_count = Some(2);
        let (body, stats) = render(&*family, &config, ProbeCase::Count(None)).unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let parts = request.pointer(content).unwrap().as_array().unwrap();
        assert_eq!(parts.len(), 4, "{name}");
        assert_eq!(request.pointer(field), Some(&json!(limit)), "{name}");
        if route.family == WireFamilyId::AnthropicMessages {
            assert!(request.get("thinking").is_none());
        }
        let data = parts[1..].iter().map(|part| {
            part.pointer("/source/data")
                .or_else(|| part.pointer("/inlineData/data"))
                .or_else(|| part.pointer("/image_url/url"))
                .or_else(|| part.get("image_url"))
                .and_then(Value::as_str)
                .map(|wire| wire.strip_prefix("data:image/png;base64,").unwrap_or(wire))
                .unwrap()
        });
        let mut encoded_size = 0;
        for (id, encoded) in data.enumerate() {
            assert_eq!(
                decode_pixel(&STANDARD.decode(encoded).unwrap()),
                [0, 0, id as u8]
            );
            encoded_size += encoded.len() as u64;
        }
        assert_eq!(stats.image_count, 3);
        assert_eq!(stats.encoded_image_bytes, encoded_size);
    }
}

#[tokio::test]
async fn local_mock_captures_http_and_stream_refusals_but_not_accepted_body() {
    let route = Route::parse("openai_responses").unwrap();
    let family = wire_family(route.family).unwrap();
    let client = build_single_attempt_http_client();
    for (index, (status, response, accepted)) in [
        ("413 Payload Too Large", b"{\"error\":\"image payload too large\"}\r\n\xff".as_slice(), false),
        ("200 OK", b"data: {\"type\":\"error\",\"code\":\"invalid_request_error\",\"message\":\"too many images\"}\n\n".as_slice(), false),
        ("200 OK", b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\"}}\n\n".as_slice(), true),
    ].into_iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = frozen(&route, "gpt-6-luna");
        config.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
        let (body, stats) = render(&*family, &config, ProbeCase::Count(Some(2))).unwrap();
        let body_len = body.len();
        let request = family.endpoint(&config, &AuthHandle::Bearer("synthetic-test-secret".into()), body);
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut http = Vec::new();
            loop {
                assert_ne!(socket.read_buf(&mut http).await.unwrap(), 0);
                if let Some(header_end) = http.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    if http.len() >= header_end + 4 + body_len {
                        break;
                    }
                }
            }
            assert!(http.starts_with(b"POST "));
            let headers = format!("HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\nAuthorization: secret\r\nCookie: secret\r\nSet-Cookie: secret\r\nX-API-Key: secret\r\nX-Custom-Token: secret\r\nX-Trace: first\r\nX-Trace: second\r\n\r\n", response.len());
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(response).await.unwrap();
        };
        let read = async {
            let response = connection::post(&client, request).await.unwrap();
            capture::observe(response, &*family, &config, stats).await.unwrap()
        };
        let (_, observation) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, read) }).await.unwrap();
        let out = broca_test_support::scratch_root().join(format!("media-limit-{index}"));
        capture::prepare(&out).unwrap();
        observation.write(&out).unwrap();
        let metadata: Value = serde_json::from_slice(&std::fs::read(out.join("response.json")).unwrap()).unwrap();
        assert_eq!(metadata["accepted"], accepted);
        assert_eq!(metadata["status"], if status.starts_with("413") { 413 } else { 200 });
        assert_eq!(metadata["image_count"], 2);
        assert_eq!(metadata["encoded_image_bytes"], stats.encoded_image_bytes);
        assert_eq!(metadata["headers"]["x-trace"], json!(["first", "second"]));
        for name in ["authorization", "cookie", "set-cookie", "x-api-key", "x-custom-token"] {
            assert!(metadata["headers"].get(name).is_none());
        }
        let saved = out.join("error-body.bin");
        if accepted {
            assert!(!saved.exists());
        } else {
            assert_eq!(std::fs::read(&saved).unwrap(), response);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(std::fs::metadata(saved).unwrap().permissions().mode() & 0o777, 0o600);
            }
        }
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), if accepted { 1 } else { 2 });
        std::fs::remove_dir_all(&out).unwrap();
    }
}
