use std::path::Path;

use broca_module_serve::store_replacement::doctor_kept_returns;
use cortexkit_doctor::{Evidence, EvidenceValue, Finding, PathCategory, Severity};

pub(super) fn checks(root: &Path) -> Vec<Finding> {
    doctor_kept_returns(root)
        .into_iter()
        .map(|kept| {
            let date = kept
                .kept_until_ms
                .and_then(|ms| i64::try_from(ms).ok())
                .and_then(chrono::DateTime::from_timestamp_millis);
            let size = kept
                .bytes
                .map_or_else(|| "an unknown size".to_owned(), size);
            let (id, severity, summary) = match date {
                Some(date) => (
                    "restore.kept_chats",
                    Severity::Info,
                    format!(
                        "The chats from before an undo are kept until {} ({size}).",
                        date.format("%-d %B %Y")
                    ),
                ),
                None => (
                    "restore.kept_chats_unknown",
                    Severity::Warning,
                    format!(
                        "Chats from before an undo stay on the disk ({size}), because the date \
                         until which to keep them can't be read."
                    ),
                ),
            };
            let mut evidence = Vec::new();
            evidence.extend(kept.bytes.map(|bytes| super::bytes("bytes", bytes)));
            evidence.extend(
                Evidence::new(
                    "folder",
                    EvidenceValue::Path {
                        category: PathCategory::Data,
                        path: kept.path.to_string_lossy().into_owned(),
                    },
                )
                .ok(),
            );
            super::finding(id, severity, &summary, evidence)
        })
        .collect()
}

fn size(bytes: u64) -> String {
    match bytes {
        1_000_000_000.. => format!("{:.1} GB", bytes as f64 / 1e9),
        1_000_000.. => format!("{} MB", bytes / 1_000_000),
        _ => "less than 1 MB".into(),
    }
}

#[test]
fn sizes_read_as_people_write_them() {
    assert_eq!(size(999_999), "less than 1 MB");
    assert_eq!(size(56_700_000), "56 MB");
    assert_eq!(size(1_250_000_000), "1.2 GB");
}

#[test]
fn doctor_lists_the_date_and_size_or_the_unjudged_folder_and_size() {
    use super::tests::Fixture;
    use cortexkit_doctor::Mode;
    use std::fs;

    let fixture = Fixture::new("kept-undo-chats");
    let exchange = "ab".repeat(16);
    let kept = fixture.state().join("restore-kept").join(&exchange);
    let unknown = fixture.state().join("restore-kept").join("cd".repeat(16));
    fs::create_dir_all(kept.join("displaced")).unwrap();
    fs::create_dir_all(&unknown).unwrap();
    let record = serde_json::json!({"version": 1, "data": {
        "run": "fixture-undo", "plan_sha256": "a".repeat(64),
        "exchange": exchange, "exchanged_at_ms": 86_400_000,
    }})
    .to_string();
    fs::write(kept.join("record.json"), &record).unwrap();
    fs::write(kept.join("displaced/chat"), [7; 10]).unwrap();
    fs::write(unknown.join("record.json"), b"not readable").unwrap();
    let findings = fixture.check(Mode::Quick);
    let kept = findings
        .iter()
        .find(|f| f.id().as_str() == "restore.kept_chats")
        .unwrap();
    assert_eq!(
        kept.summary(),
        "The chats from before an undo are kept until 1 February 1970 (less than 1 MB)."
    );
    assert_eq!(
        *kept.evidence()[0].value(),
        EvidenceValue::Bytes(record.len() as u64 + 10)
    );
    let unjudged = findings
        .iter()
        .find(|f| f.id().as_str() == "restore.kept_chats_unknown")
        .unwrap();
    assert_eq!(*unjudged.evidence()[0].value(), EvidenceValue::Bytes(12));
    let EvidenceValue::Path { path, .. } = unjudged.evidence()[1].value() else {
        panic!("folder evidence missing")
    };
    // Compared as paths: Windows takes both separators, and the two were put together differently.
    assert_eq!(std::path::Path::new(path), unknown);
}
