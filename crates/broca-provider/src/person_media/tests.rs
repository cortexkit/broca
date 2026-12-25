use super::*;
use crate::{
    media_profile::{select_media_profile, ByteLimit},
    spec::{InputModalities, WireFamilyId},
};
use broca_protocol::content::Role;

fn profile(family: WireFamilyId, modalities: &[&str]) -> MediaProfile {
    select_media_profile(
        family,
        Some(crate::media_profile::MediaQuirk::Anthropic),
        "gemini-3-pro",
        InputModalities::from_value(&serde_json::json!(modalities)),
        Some(200_000),
    )
}
fn reference(kind: MediaKind, mime: &str) -> MediaRef {
    MediaRef {
        kind,
        mime: mime.into(),
        byte_size: 8,
        sha256: "a".repeat(64),
        width: (kind == MediaKind::Image).then_some(100),
        height: (kind == MediaKind::Image).then_some(100),
    }
}
fn input(media: MediaRef) -> Message {
    Message::new(Role::User, vec![ContentBlock::Media(media)])
}

fn responses_audio_profile(family: WireFamilyId, audio: bool) -> MediaProfile {
    let modalities: &[&str] = if audio {
        &["text", "image", "pdf", "audio"]
    } else {
        &["text", "image", "pdf"]
    };
    select_media_profile(
        family,
        Some(crate::media_profile::MediaQuirk::Openai),
        if audio {
            "gpt-6.3-astra"
        } else {
            "gpt-6.2-astra"
        },
        InputModalities::from_value(&serde_json::json!(modalities)),
        None,
    )
}

const RESPONSES_FAMILIES: [WireFamilyId; 2] = [
    WireFamilyId::OpenAiResponses,
    WireFamilyId::OpenAiResponsesChatgpt,
];

#[test]
fn responses_audio_admission_checks_catalog_and_mime() {
    for family in RESPONSES_FAMILIES {
        let profile = responses_audio_profile(family, true);
        for mime in ["audio/wav", "audio/mpeg", "audio/mp4", "audio/ogg"] {
            check_item(
                Some(&profile),
                "gpt-6.3-astra",
                &reference(MediaKind::Audio, mime),
            )
            .unwrap();
        }
        for mime in ["audio/pcm", "audio/webm", "audio/unknown"] {
            let refusal = check_item(
                Some(&profile),
                "gpt-6.3-astra",
                &reference(MediaKind::Audio, mime),
            )
            .unwrap_err();
            assert_eq!(refusal.reason, MediaMarkerReason::Mime);
            assert_eq!(refusal.modality, "audio");
        }
        let old_model = responses_audio_profile(family, false);
        let refusal = check_item(
            Some(&old_model),
            "gpt-6.2-astra",
            &reference(MediaKind::Audio, "audio/wav"),
        )
        .unwrap_err();
        assert_eq!(refusal.reason, MediaMarkerReason::Modality);
        assert_eq!(refusal.model, "gpt-6.2-astra");
        assert_eq!(refusal.modality, "audio");
    }
}

#[test]
fn responses_audio_item_cap_counts_the_data_url_prefix() {
    for family in RESPONSES_FAMILIES {
        let profile = responses_audio_profile(family, true);
        let mut audio = reference(MediaKind::Audio, "audio/wav");
        // 39,321,585 decoded bytes -> 52,428,780 base64 bytes + 22 prefix bytes, two over 50 MiB.
        audio.byte_size = 39_321_582;
        check_item(Some(&profile), "gpt-6.3-astra", &audio).unwrap();
        check_protected_payload(Some(&profile), "gpt-6.3-astra", [&input(audio.clone())]).unwrap();
        audio.byte_size += 1;
        let refusal = check_item(Some(&profile), "gpt-6.3-astra", &audio).unwrap_err();
        assert_eq!(refusal.reason, MediaMarkerReason::TooLarge);
        assert_eq!(refusal.modality, "audio");
    }
}

#[test]
fn responses_audio_decoded_request_cap_includes_earlier_turns() {
    for family in RESPONSES_FAMILIES {
        let profile = responses_audio_profile(family, true);
        let mut audio = reference(MediaKind::Audio, "audio/wav");
        audio.byte_size = 32 * 1024 * 1024;
        let earlier = input(audio.clone());
        check_protected_payload(
            Some(&profile),
            "gpt-6.3-astra",
            [&earlier, &input(audio.clone())],
        )
        .unwrap();
        audio.byte_size += 1;
        let refusal =
            check_protected_payload(Some(&profile), "gpt-6.3-astra", [&earlier, &input(audio)])
                .unwrap_err();
        assert_eq!(refusal.reason, MediaMarkerReason::RequestCap);
        assert_eq!(refusal.modality, "audio");
    }
}

#[test]
fn pdf_without_catalog_modality_names_pdf_model_and_reason() {
    let profile = profile(WireFamilyId::AnthropicMessages, &["text", "image"]);
    let error = check_item(
        Some(&profile),
        "anthropic/text-only",
        &reference(MediaKind::Document, "application/pdf"),
    )
    .unwrap_err();
    assert_eq!(error.modality, "pdf");
    assert_eq!(error.model, "anthropic/text-only");
    assert_eq!(error.reason, MediaMarkerReason::Modality);
    assert_eq!(
        error.to_string(),
        "media_unsupported: pdf for model anthropic/text-only: modality"
    );
}

#[test]
fn chatgpt_audio_without_catalog_fact_is_modality_refusal() {
    let profile = profile(WireFamilyId::OpenAiResponsesChatgpt, &["text"]);
    let error = check_item(
        Some(&profile),
        "openai/audio-model",
        &reference(MediaKind::Audio, "audio/wav"),
    )
    .unwrap_err();
    assert_eq!(error.reason, MediaMarkerReason::Modality);
    assert_eq!(error.modality, "audio");
    assert_eq!(error.model, "openai/audio-model");
}

#[test]
fn item_gate_accepts_detected_mime_and_refuses_profile_size_and_mime() {
    let mut profile = profile(WireFamilyId::AnthropicMessages, &["text", "image"]);
    let image = reference(MediaKind::Image, "image/png");
    check_item(Some(&profile), "m", &image).unwrap();
    profile.image.max_item_bytes = Some(ByteLimit::Decoded(7));
    assert_eq!(
        check_item(Some(&profile), "m", &image).unwrap_err().reason,
        MediaMarkerReason::TooLarge
    );
    profile.image.max_item_bytes = None;
    let mut bad = image;
    bad.mime = "image/bmp".into();
    assert_eq!(
        check_item(Some(&profile), "m", &bad).unwrap_err().reason,
        MediaMarkerReason::Mime
    );
    assert_eq!(
        check_item(None, "m", &bad).unwrap_err().reason,
        MediaMarkerReason::Modality
    );
}

#[test]
fn request_cap_counts_every_protected_input_and_duplicate_reference() {
    let mut profile = profile(WireFamilyId::AnthropicMessages, &["text", "image"]);
    profile.image.max_count = Some(1);
    let first = input(reference(MediaKind::Image, "image/png"));
    let second = first.clone();
    check_protected_payload(Some(&profile), "m", [&first]).unwrap();
    check_protected_payload(Some(&profile), "m", [&second]).unwrap();
    assert_eq!(
        check_protected_payload(Some(&profile), "m", [&first, &second])
            .unwrap_err()
            .reason,
        MediaMarkerReason::RequestCap
    );
}

#[test]
fn protected_encoded_payload_bound_omits_text_and_envelope_bytes() {
    let mut profile = profile(WireFamilyId::AnthropicMessages, &["text", "image"]);
    let mut image = reference(MediaKind::Image, "image/png");
    image.byte_size = 768;
    let mut message = input(image.clone());
    message.content.insert(
        0,
        ContentBlock::Text {
            text: "x".repeat(2000).into(),
        },
    );
    profile.request_cap_bytes = 1024;
    check_protected_payload(Some(&profile), "m", [&message]).unwrap();
    profile.request_cap_bytes = 1023;
    assert_eq!(
        check_protected_payload(Some(&profile), "m", [&message])
            .unwrap_err()
            .reason,
        MediaMarkerReason::RequestCap
    );
    profile.request_cap_bytes = 32_000_000;
    image.width = Some(2500);
    let message = input(image);
    check_protected_payload(Some(&profile), "m", std::iter::repeat_n(&message, 20)).unwrap();
    assert_eq!(
        check_protected_payload(Some(&profile), "m", std::iter::repeat_n(&message, 21))
            .unwrap_err()
            .reason,
        MediaMarkerReason::RequestCap
    );
}

#[test]
fn per_family_mime_gate_uses_detected_container_spellings() {
    use crate::media_profile::MediaQuirk;
    let google = select_media_profile(
        WireFamilyId::Gemini,
        Some(MediaQuirk::Google),
        "gemini-3-pro",
        InputModalities::from_value(&serde_json::json!(["image", "audio", "video"])),
        Some(200_000),
    );
    assert_eq!(
        check_item(
            Some(&google),
            "google/m",
            &reference(MediaKind::Image, "image/gif")
        )
        .unwrap_err()
        .reason,
        MediaMarkerReason::Mime
    );
    check_item(
        Some(&google),
        "google/m",
        &reference(MediaKind::Video, "video/x-ms-wmv"),
    )
    .unwrap();
    assert_eq!(
        check_item(
            Some(&google),
            "google/m",
            &reference(MediaKind::Video, "video/x-matroska")
        )
        .unwrap_err()
        .reason,
        MediaMarkerReason::Mime
    );
    let bedrock = select_media_profile(
        WireFamilyId::BedrockConverse,
        None,
        "nova",
        google.modalities,
        Some(200_000),
    );
    check_item(
        Some(&bedrock),
        "bedrock/m",
        &reference(MediaKind::Video, "video/x-matroska"),
    )
    .unwrap();
    assert_eq!(
        check_item(
            Some(&bedrock),
            "bedrock/m",
            &reference(MediaKind::Audio, "audio/aiff")
        )
        .unwrap_err()
        .reason,
        MediaMarkerReason::Mime
    );
    check_item(
        Some(&bedrock),
        "bedrock/m",
        &reference(MediaKind::Audio, "audio/mp4"),
    )
    .unwrap();
}

/// Screenshots come as WebP, so every route that takes pictures has to take that one.
#[test]
fn every_picture_route_takes_webp() {
    use crate::media_profile::MediaQuirk;
    let routes = [
        (
            WireFamilyId::AnthropicMessages,
            MediaQuirk::Anthropic,
            "claude-opus-5-6",
        ),
        (
            WireFamilyId::OpenAiResponses,
            MediaQuirk::Openai,
            "gpt-6.3-astra",
        ),
        (WireFamilyId::OpenAiChat, MediaQuirk::Xai, "grok-4.3"),
        (WireFamilyId::OpenAiChat, MediaQuirk::Kimi, "k3.2-flash"),
        (WireFamilyId::Gemini, MediaQuirk::Google, "gemini-4-pro"),
    ];
    for (family, quirk, model) in routes {
        let modalities = InputModalities::from_value(&serde_json::json!(["text", "image"]));
        let profile = select_media_profile(family, Some(quirk), model, modalities, None);
        let webp = reference(MediaKind::Image, "image/webp");
        assert!(accepts_mime(&profile, &webp), "{model}");
    }
}
