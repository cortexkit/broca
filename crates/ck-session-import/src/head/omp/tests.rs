use std::fs::{self, File};
use std::path::{Path, PathBuf};

use broca_protocol::{ContentBlock, Role, ToolOutput, ToolOutputPart};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{read, read_journal, survey, Import, Row, MAX_JOURNAL_BYTES};
use crate::head::tests::accept;

const MAX_IMAGE_BYTES: u64 = 32 * 1024 * 1024;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/omp-19.4.9")
}

fn journal(name: &str) -> Vec<u8> {
    read_journal(
        &fixtures()
            .join("sessions/fixture")
            .join(format!("{name}.jsonl")),
    )
    .unwrap()
}

fn import(name: &str) -> Import {
    read(
        &journal(name),
        &fixtures().join("blobs"),
        MAX_IMAGE_BYTES,
        &mut accept,
    )
    .unwrap()
}

fn entry_id(position: usize) -> String {
    format!("{position:08x}")
}

fn synthetic_journal(entries: impl IntoIterator<Item = Value>) -> Vec<u8> {
    let mut bytes = json!({
        "type": "session", "version": 3, "id": "synthetic", "cwd": "/synthetic",
    })
    .to_string()
    .into_bytes();
    for (index, mut row) in entries.into_iter().enumerate() {
        row["id"] = json!(entry_id(index + 1));
        if index != 0 && row.get("parentId").is_none() {
            row["parentId"] = json!(entry_id(index));
        }
        bytes.push(b'\n');
        bytes.extend(row.to_string().bytes());
    }
    bytes
}

fn original(number: usize) -> Value {
    json!({"type": "message", "message": {"role": "user", "content": [
        {"type": "fallback"}, {"type": "text", "text": format!("original {number}")},
    ]}})
}

fn compaction(first_kept: usize) -> Value {
    json!({"type": "compaction", "summary": "summary", "firstKeptEntryId": entry_id(first_kept)})
}

fn magic_context(first_kept: usize) -> Value {
    let mut row = compaction(first_kept);
    row["fromExtension"] = json!(true);
    row["details"] = json!({"source": "magic-context"});
    row
}

#[test]
fn restores_sixty_originals_behind_two_magic_context_compactions() {
    let mut last = magic_context(38);
    last["runtime"] = json!({"version": "19.4.9"});
    let bytes = synthetic_journal(
        (1..=36)
            .map(original)
            .chain([magic_context(13)])
            .chain((37..=60).map(original))
            .chain([last]),
    );
    let blobs = fixtures().join("blobs");
    let placed = read(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept).unwrap();
    let listing = survey(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept);
    assert_eq!((placed.rows.len(), listing.message_count), (60, Some(60)));
    assert!(listing.supported);
    assert_eq!(listing.metadata.as_ref(), Some(&placed.metadata));
    assert_eq!(placed.metadata.folder.as_deref(), Some("/synthetic"));
    assert_eq!(placed.metadata.writer_version.as_deref(), Some("19.4.9"));
    for (number, row) in (1..=60).zip(&placed.rows) {
        let position = number + usize::from(number > 36);
        assert_eq!(row.message.mid, Some(entry_id(position)));
        assert_eq!(row.source_entry, position as u64);
        assert!(!row.finished_summary);
        assert_eq!(
            row.message.message.content,
            [super::mapping::text_block(format!("original {number}"))],
        );
        assert_eq!(row.source_parts.as_deref(), Some([1].as_slice()));
        assert_eq!(row.source_text_ordinals, [Some(0)]);
        assert_eq!(row.pi.entry_type, "message");
        assert_eq!(row.pi.role.as_deref(), Some("user"));
        assert_eq!(row.pi.has_tool_call_id, None);
    }
}

fn assert_selection(entries: impl IntoIterator<Item = Value>, expected: &[(u64, bool)]) {
    let bytes = synthetic_journal(entries);
    let blobs = fixtures().join("blobs");
    let placed = read(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept).unwrap();
    let listing = survey(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept);
    assert!(listing.supported);
    assert_eq!(listing.message_count, Some(expected.len()));
    assert_eq!(
        placed
            .rows
            .iter()
            .map(|row| (row.source_entry, row.finished_summary))
            .collect::<Vec<_>>(),
        expected,
    );
}

#[test]
fn magic_context_does_not_override_native_or_other_extension_cuts() {
    let native = [
        original(1),
        original(2),
        compaction(2),
        magic_context(1),
        original(5),
    ];
    assert_selection(native.clone(), &[(3, true), (2, false), (5, false)]);

    let mut other = compaction(5);
    other["fromExtension"] = json!(true);
    other["details"] = json!({"source": "other-extension"});
    assert_selection(
        native
            .into_iter()
            .chain([other, magic_context(1), original(8)]),
        &[(6, true), (5, false), (8, false)],
    );
}

#[test]
fn magic_context_does_not_restore_originals_across_a_reset() {
    let reset = [
        original(1),
        magic_context(1),
        original(3),
        json!({"type": "reset_boundary"}),
        original(5),
    ];
    assert_selection(reset.clone(), &[(5, false)]);
    assert_selection(
        reset
            .into_iter()
            .chain([magic_context(1), original(7), magic_context(3)]),
        &[(5, false), (7, false)],
    );
}

#[test]
fn magic_context_recovery_stays_on_the_active_branch() {
    let mut leaf = original(5);
    leaf["parentId"] = json!(entry_id(3));
    leaf["fromExtension"] = json!(true);
    leaf["details"] = json!({"source": "magic-context"});
    let mut abandoned = compaction(1);
    abandoned["parentId"] = json!(entry_id(4));
    abandoned["activeLeafId"] = json!(entry_id(5));
    assert_selection(
        [
            original(1),
            original(2),
            magic_context(2),
            json!({"type": "futureEntry", "parentId": entry_id(1)}),
            leaf,
            abandoned,
        ],
        &[(1, false), (2, false), (4, false)],
    );
}

#[test]
fn compaction_requires_both_exact_magic_context_marker_fields() {
    let details = json!({"source": "magic-context"});
    for fields in [
        json!({"details": details}),
        json!({"fromExtension": true}),
        json!({"fromExtension": "true", "details": details}),
        json!({"fromExtension": false, "details": details}),
        json!({"fromExtension": true, "details": {"source": "Magic-Context"}}),
        json!({"fromExtension": true, "details": {"source": ["magic-context"]}}),
    ] {
        let mut ordinary = compaction(2);
        ordinary
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert_selection(
            [original(1), original(2), ordinary, magic_context(1)],
            &[(3, true), (2, false)],
        );
    }
}

#[test]
fn recovered_originals_still_require_supported_entries_and_available_blobs() {
    let missing_image = json!({"type": "message", "message": {"role": "user", "content": [{
        "type": "image", "mimeType": "image/png", "data": format!("blob:sha256:{}", "1".repeat(64)),
    }]}});
    let blobs = fixtures().join("blobs");
    for (entry, code) in [
        (missing_image, "blob_missing"),
        (json!({"type": "futureEntry"}), "unknown_entry"),
    ] {
        let bytes = synthetic_journal([entry, original(2), magic_context(2)]);
        let refused = read(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept).unwrap_err();
        assert_eq!(
            (refused.code, refused.entry.as_deref()),
            (code, Some(entry_id(1).as_str()))
        );
        let listing = survey(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept);
        assert!(!listing.supported);
        assert_eq!(listing.message_count, None);
        assert_eq!(listing.unsupported, Some(refused));
    }
}

fn builder_wrapped(message: &Value) -> bool {
    matches!(
        message["role"].as_str(),
        Some("custom" | "branchSummary" | "fileMention" | "bashExecution" | "pythonExecution")
    )
}

fn builder_block(block: &Value) -> Option<Value> {
    Some(match block["type"].as_str().unwrap() {
        "text" => json!(["text", block["text"]]),
        "thinking" => json!(["reasoning", block["thinking"]]),
        "toolCall" => json!(["tool_call", block["id"]]),
        "image" => {
            let bytes = crate::head::base64_bytes(block["data"].as_str().unwrap()).unwrap();
            json!(["media", format!("{:x}", Sha256::digest(bytes))])
        }
        "redactedThinking" | "anthropicServerTool" | "fallback" => return None,
        kind => panic!("unknown recorded builder block: {kind}"),
    })
}

fn builder_blocks(message: &Value, role: &str) -> Option<Vec<Value>> {
    if builder_wrapped(message) {
        return None;
    }
    if role == "compactionSummary" {
        let mut blocks = vec![json!(["text", message["summary"]])];
        for field in ["retainedPrompts", "blocks"] {
            blocks.extend(
                message[field]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|block| block["type"] != "image")
                    .filter_map(builder_block),
            );
        }
        return Some(blocks);
    }
    let blocks = if let Some(text) = message["content"].as_str() {
        vec![json!(["text", text])]
    } else {
        message["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(builder_block)
            .collect()
    };
    if role == "toolResult" {
        Some(vec![json!(["tool_result", message["toolCallId"], blocks])])
    } else {
        Some(blocks)
    }
}

fn projected_builder(recording: &Value) -> Vec<Value> {
    let messages = recording["context"]["messages"].as_array().unwrap();
    let origins = recording["origins"].as_array().unwrap();
    assert_eq!(messages.len(), origins.len());
    messages
        .iter()
        .zip(origins)
        .filter_map(|(message, origin)| {
            let role = message["role"].as_str().unwrap();
            if role == "developer"
                || message["excludeFromContext"] == true
                || message["customType"] == "experimental_context_notes"
            {
                return None;
            }
            let blocks = builder_blocks(message, role);
            if role == "assistant" && blocks.as_ref().is_some_and(Vec::is_empty) {
                return None;
            }
            let role = match role {
                "assistant" => "assistant",
                "toolResult" => "tool",
                _ => "user",
            };
            Some(json!([origin["id"], origin["position"], role, blocks]))
        })
        .collect()
}

fn placed_block(block: &ContentBlock) -> Value {
    match block {
        ContentBlock::Text { text } => json!(["text", text.as_str()]),
        ContentBlock::Reasoning { text, signature } => {
            assert!(signature.is_none());
            json!(["reasoning", text.as_str()])
        }
        ContentBlock::Media(media) => json!(["media", media.sha256]),
        ContentBlock::ToolCall(call) => {
            assert!(call.thought_signature.is_none() && call.provider_state.is_none());
            json!(["tool_call", call.tool_call_id.0])
        }
        ContentBlock::ToolResult(result) => {
            let ToolOutput::Parts { parts } = &result.output else {
                panic!("expected ordered result parts")
            };
            let parts: Vec<_> = parts
                .iter()
                .map(|part| match part {
                    ToolOutputPart::Text { text } => json!(["text", text.as_str()]),
                    ToolOutputPart::Media { media } => json!(["media", media.sha256]),
                })
                .collect();
            json!(["tool_result", result.tool_call_id.0, parts])
        }
        other => panic!("unexpected placed block: {other:?}"),
    }
}

fn projected_import(rows: &[Row], recording: &Value) -> Vec<Value> {
    let wrapped: Vec<_> = recording["context"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .zip(recording["origins"].as_array().unwrap())
        .filter(|(message, _)| builder_wrapped(message))
        .map(|(_, origin)| origin["id"].as_str().unwrap())
        .collect();
    rows.iter()
        .map(|row| {
            let mid = row.message.mid.as_deref().unwrap();
            let blocks = (!wrapped.contains(&mid)).then(|| {
                row.message
                    .message
                    .content
                    .iter()
                    .map(placed_block)
                    .collect::<Vec<_>>()
            });
            json!([mid, row.source_entry, row.message.message.role, blocks])
        })
        .collect()
}

#[test]
fn matches_pinned_builder_for_all_oracle_fixtures() {
    let recordings: Value =
        serde_json::from_slice(&fs::read(fixtures().join("builder.json")).unwrap()).unwrap();
    let recordings = recordings.as_object().unwrap();
    let expected = [
        "01-compaction",
        "02-compaction-then-clear",
        "03-clear-then-compaction",
        "04a-snapcompact-text",
        "04b-snapcompact-plain",
        "04c-snapcompact-budget",
        "05a-missing-kept",
        "05b-invalid-kept",
        "06-null-leaf",
        "06-dangling-leaf",
        "07-cleanup",
        "08-dropped",
        "09a-v1",
        "09b-v2",
        "09c-unindexed",
        "10-truncated",
    ];
    assert_eq!(recordings.len(), expected.len());
    for name in expected {
        let recording = &recordings[name];
        let placed = import(name);
        assert_eq!(
            projected_import(&placed.rows, recording),
            projected_builder(recording),
            "{name}"
        );
        let listing = survey(
            &journal(name),
            &fixtures().join("blobs"),
            MAX_IMAGE_BYTES,
            &mut accept,
        );
        assert!(listing.supported, "{name}: {listing:?}");
        assert_eq!(listing.metadata.as_ref(), Some(&placed.metadata), "{name}");
        assert_eq!(listing.message_count, Some(placed.rows.len()), "{name}");
    }
}

#[test]
fn fixture_input_hash_covers_generator_and_mutations() {
    let mut hash = Sha256::new();
    for name in ["generate.ts", "inputs.json", "mutations.json"] {
        hash.update(fs::read(fixtures().join(name)).unwrap());
    }
    assert_eq!(
        format!("{:x}\n", hash.finalize()),
        fs::read_to_string(fixtures().join("INPUT_SHA256")).unwrap()
    );
}

#[test]
fn survey_and_import_report_same_typed_refusals() {
    for (name, code, id) in [
        ("refuse-block", "unknown_block", Some("00000002")),
        ("refuse-entry", "unknown_entry", Some("00000002")),
        ("refuse-role", "unknown_entry", Some("00000002")),
        ("refuse-cycle", "unknown_entry", Some("00000002")),
        ("refuse-header", "header_invalid", None),
        ("refuse-blob-missing", "blob_missing", Some("00000003")),
        ("refuse-blob-malformed", "unknown_block", Some("00000003")),
    ] {
        let bytes = journal(name);
        let blobs = fixtures().join("blobs");
        let refused = read(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept).unwrap_err();
        assert_eq!(
            (refused.code, refused.entry.as_deref()),
            (code, id),
            "{name}"
        );
        let listing = survey(&bytes, &blobs, MAX_IMAGE_BYTES, &mut accept);
        assert!(!listing.supported, "{name}");
        assert_eq!(listing.unsupported.as_ref(), Some(&refused), "{name}");
        assert_eq!(
            listing.metadata.is_none(),
            code == "header_invalid",
            "{name}"
        );
        assert_eq!(listing.message_count, None, "{name}");
    }
}

#[test]
fn admits_a_blob_under_a_noncanonical_directory_path() {
    let blobs = fixtures().join("blobs").join("..").join("blobs");
    let mut validated = 0;
    let mut check = |bytes: &[u8], mime: &str| {
        validated += 1;
        accept(bytes, mime)
    };
    read(
        &journal("01-compaction"),
        &blobs,
        MAX_IMAGE_BYTES,
        &mut check,
    )
    .unwrap();
    assert_eq!(validated, 1);
}

#[test]
fn blob_names_cannot_address_files_outside_blobs() {
    let fixture = fixtures();
    let blobs = fixture.join("blobs");
    let outside = fixture.join("outside.png").canonicalize().unwrap();
    let entry = String::from_utf8(journal("refuse-blob-missing")).unwrap();
    let mut must_not_validate = |_: &[u8], _: &str| panic!("outside blob reached the validator");
    for name in ["../outside.png", outside.to_str().unwrap()] {
        let data = serde_json::to_string(&format!("blob:sha256:{name}")).unwrap();
        let entry = entry.replace(
            "\"blob:sha256:9eeefeb62e3272a1a8496ac941006f05a5fc97aa7a7a862731e1afb11d979147\"",
            &data,
        );
        let err = read(
            entry.as_bytes(),
            &blobs,
            MAX_IMAGE_BYTES,
            &mut must_not_validate,
        )
        .unwrap_err();
        assert_eq!(
            (err.code, err.entry.as_deref()),
            ("unknown_block", Some("00000003")),
            "{name}"
        );
    }
}

#[test]
fn blob_symlink_outside_agent_is_refused_without_media_validation() {
    let blobs = fixtures().join("blobs");
    let entry = journal("refuse-blob-outside");
    // Git on Windows can be configured to check a symbolic link out as a text file.
    if std::env::consts::OS == "windows"
        && !blobs
            .join("0".repeat(64))
            .symlink_metadata()
            .unwrap()
            .is_symlink()
    {
        return;
    }
    let mut must_not_validate = |_: &[u8], _: &str| panic!("outside blob reached the validator");
    let err = read(&entry, &blobs, MAX_IMAGE_BYTES, &mut must_not_validate).unwrap_err();
    assert_eq!(
        (err.code, err.entry.as_deref()),
        ("import_path_refused", Some("00000003"))
    );
    assert_eq!(
        survey(&entry, &blobs, MAX_IMAGE_BYTES, &mut must_not_validate).unsupported,
        Some(err)
    );
}

#[cfg(unix)]
#[test]
fn linked_blob_directory_is_not_admitted_as_the_blob_root() {
    let scratch = broca_test_support::scratch_root().join("omp-linked-blobs");
    fs::create_dir(&scratch).unwrap();
    let blobs = scratch.join("blobs");
    std::os::unix::fs::symlink(fixtures().join("blobs"), &blobs).unwrap();
    let mut must_not_validate = |_: &[u8], _: &str| panic!("outside blob reached the validator");
    let err = read(
        &journal("01-compaction"),
        &blobs,
        MAX_IMAGE_BYTES,
        &mut must_not_validate,
    )
    .unwrap_err();
    assert_eq!(
        (err.code, err.entry.as_deref()),
        ("import_path_refused", Some("00000003"))
    );
    fs::remove_dir_all(scratch).unwrap();
}

#[test]
fn size_limits_reject_sparse_journal_and_blob() {
    let scratch = broca_test_support::scratch_root().join("omp-reader-limits");
    fs::create_dir(&scratch).unwrap();
    let path = scratch.join("oversized.jsonl");
    File::create(&path)
        .unwrap()
        .set_len(MAX_JOURNAL_BYTES + 1)
        .unwrap();
    let err = read_journal(&path).unwrap_err();
    assert_eq!((err.code, err.entry), ("too_large", None));

    let blobs = scratch.canonicalize().unwrap().join("blobs");
    fs::create_dir(&blobs).unwrap();
    let bytes = journal("01-compaction");
    let kept_image_digest = "5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15";
    File::create(blobs.join(kept_image_digest))
        .unwrap()
        .set_len(MAX_IMAGE_BYTES + 1)
        .unwrap();
    let mut must_not_validate = |_: &[u8], _: &str| panic!("oversized image reached the validator");
    let err = read(&bytes, &blobs, MAX_IMAGE_BYTES, &mut must_not_validate).unwrap_err();
    assert_eq!(
        (err.code, err.entry.as_deref()),
        ("too_large", Some("00000003"))
    );
    assert_eq!(
        survey(&bytes, &blobs, MAX_IMAGE_BYTES, &mut must_not_validate).unsupported,
        Some(err)
    );
    fs::remove_dir_all(scratch).unwrap();
}

#[test]
fn row_facts_and_survey_use_physical_activity_and_selected_writer() {
    let compacted = import("01-compaction");
    assert!(compacted.rows[0].finished_summary);
    assert_eq!(
        compacted
            .rows
            .iter()
            .map(|row| row.source_entry)
            .collect::<Vec<_>>(),
        [4, 2, 3, 5]
    );
    assert_eq!(compacted.rows[1].message.media.len(), 1);
    assert_eq!(compacted.metadata.updated_at_ms, Some(1_735_689_607_000));
    assert_eq!(compacted.metadata.writer_version.as_deref(), Some("19.4.9"));

    let truncated = import("10-truncated");
    assert_eq!(truncated.malformed_lines, 2);
    assert_eq!(truncated.metadata.title, None);
    assert_eq!(truncated.metadata.created_at_ms, Some(1_735_689_600_000));
    assert_eq!(truncated.metadata.updated_at_ms, Some(1_735_689_602_000));
    assert_eq!(
        truncated.metadata.folder.as_deref(),
        Some("/synthetic/omp-fixture")
    );
    assert_eq!(
        import("fork").metadata.parent_session.as_deref(),
        Some("/synthetic/agent/sessions/fixture/01-compaction.jsonl")
    );

    let dropped = import("08-dropped");
    assert_eq!(dropped.dropped_system_messages, 1);
    assert_eq!(dropped.dropped_blocks, 3);
    assert_eq!(dropped.rows[0].message.message.role, Role::User);
}

#[test]
fn wraps_shell_and_file_mentions_as_user_text() {
    let placed = import("07-cleanup");
    let row = |mid| {
        placed
            .rows
            .iter()
            .find(|row| row.message.mid.as_deref() == Some(mid))
            .unwrap()
    };
    let shell = row("0000000e");
    assert_eq!(shell.message.message.role, Role::User);
    assert_eq!(shell.message.message.content, [
        super::mapping::text_block("Ran `printf synthetic`\n```\nsynthetic\n```\n\n[exit code 2]\n\n[Showing lines 5-5 of 5 (9B limit). Read local://42.log for full output]"),
    ]);
    let mention = row("0000000d");
    assert_eq!(mention.message.message.role, Role::User);
    assert_eq!(mention.message.media.len(), 1);
    assert_eq!(mention.message.message.content[0], super::mapping::text_block("<file path=\"synthetic.txt\">\nFile mention text.\n</file>\n<file path=\"synthetic.png\">\n</file>"));
}
