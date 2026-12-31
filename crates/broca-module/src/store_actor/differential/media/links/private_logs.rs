use broca_test_support::{capture_logs, LogEvent};

use super::*;

cipher_tests!(upload_link_refusals_keep_private_evidence_out_of_logs);

const COMMIT_MIME: &str = "image/x-test-private-commit-mime";
const BAD_VALUE: &str = "test-private-malformed-byte-count";

#[derive(Clone, Copy, Debug)]
enum Fault {
    Conflict,
    Malformed,
    Namespace,
    Index,
    Object,
}

impl Fault {
    fn entries(self, png: &[u8]) -> Vec<Value> {
        let valid = entry(TAG, png, COMMIT_MIME);
        let mut entries = vec![valid.clone()];
        match self {
            Self::Conflict => entries.push(entry(TAG, png, "image/x-test-conflicting-commit-mime")),
            Self::Malformed => {
                let mut bad = valid;
                bad["bytes"] = json!(BAD_VALUE);
                entries.push(bad);
            }
            _ => {}
        }
        entries
    }

    fn code(self) -> &'static str {
        match self {
            Self::Conflict | Self::Malformed => "unknown_upload",
            Self::Namespace | Self::Index | Self::Object => "upload_store_failed",
        }
    }
}

async fn upload_link_refusals_keep_private_evidence_out_of_logs(cipher: Cipher) {
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/png").unwrap();
    let healthy = side(Vec::new(), cipher).await;
    std::fs::write(origin(&healthy), ORIGIN).unwrap();
    let mut writer = plant(
        &healthy,
        &healthy.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, COMMIT_MIME)],
        reference.clone(),
        &png,
    )
    .await;
    writer.seal(None, 1_000).await.unwrap();
    writer.close().await.unwrap();
    assert_healthy(&healthy, &png).await;

    for fault in [
        Fault::Conflict,
        Fault::Malformed,
        Fault::Namespace,
        Fault::Index,
        Fault::Object,
    ] {
        let store = side(Vec::new(), cipher).await;
        std::fs::write(origin(&store), ORIGIN).unwrap();
        let mut writer = plant(
            &store,
            &store.key,
            &core(),
            Acceptance::Direct,
            fault.entries(&png),
            reference.clone(),
            &png,
        )
        .await;
        let copies = writer.stored_media_copies(&reference.sha256).await.unwrap();
        assert_eq!(copies.len(), 1);
        writer.seal(None, 1_000).await.unwrap();
        let index = objects(&store, &store.key).join(writer.head().id_index.as_ref().unwrap());
        writer.close().await.unwrap();
        let actor = link_actor(&store).await;

        // The IO failures replace an existing, readable file with a directory. Restore it
        // afterwards to prove that no unrelated fault refused the upload.
        let damaged = match fault {
            Fault::Namespace => {
                std::fs::write(origin(&store), b"test-private-origin-data").unwrap();
                None
            }
            Fault::Index => Some(index),
            Fault::Object => Some(object_file(&store, copies[0].object.seq)),
            Fault::Conflict | Fault::Malformed => None,
        };
        let mut forbidden = vec![
            TAG.to_owned(),
            COMMIT_MIME.to_owned(),
            BAD_VALUE.to_owned(),
            "image/x-test-conflicting-commit-mime".into(),
            "test-private-origin-data".into(),
            "invalid upload namespace file".into(),
            "invalid upload namespace size".into(),
            reference.sha256.clone(),
            base64(&png),
            PNG.to_owned(),
            format!("{png:?}"),
        ];
        if let Some(path) = &damaged {
            std::fs::rename(path, path.with_extension("healthy")).unwrap();
            std::fs::create_dir(path).unwrap();
            let raw = std::fs::read(path).unwrap_err().to_string();
            forbidden.push(raw.split(" (os error").next().unwrap().into());
        }

        for operation in OPERATIONS {
            let (reply, logs) = capture_logs(operation.call(&store.registry, &store.key, ID)).await;
            if fault.code() == "unknown_upload" {
                operation.assert_gone(reply, ID, fault.code());
            } else {
                assert_upload_error(reply, ID, fault.code(), None);
            }
            if fault.code() != "unknown_upload" || !matches!(operation, Operation::Status) {
                assert_refusal_logged(&logs, "refused an upload request", fault);
            }
            assert_link_warning(&logs, fault);
            assert_private(&logs, &forbidden, fault);
        }

        let mut request = photo("must not send", &[ID]);
        let (outcome, logs) = capture_logs(actor.stage_media(&mut request, None)).await;
        let Err(SendOutcome::Upload(error)) = outcome else {
            panic!("{fault:?}: the actor did not return an upload refusal");
        };
        assert_eq!(error.code, fault.code(), "{fault:?}");
        assert_eq!(error.subject, ID, "{fault:?}");
        assert!(logs.iter().any(|event| {
            event.message() == "store actor operation failed"
                && event
                    .fields
                    .get("code")
                    .is_some_and(|code| code == fault.code())
        }));
        assert_link_warning(&logs, fault);
        forbidden.push(ID.into());
        assert_private(&logs, &forbidden, fault);
        drop(actor);

        if let Some(path) = damaged {
            std::fs::remove_dir(&path).unwrap();
            std::fs::rename(path.with_extension("healthy"), path).unwrap();
        }
        if matches!(fault, Fault::Namespace) {
            std::fs::write(origin(&store), ORIGIN).unwrap();
        }
        if fault.code() == "upload_store_failed" {
            assert_healthy(&store, &png).await;
        }
    }
}

async fn assert_healthy(store: &Side, png: &[u8]) {
    for operation in OPERATIONS {
        operation.assert_linked(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            png,
            COMMIT_MIME,
        );
    }
    let actor = link_actor(store).await;
    let staged = actor
        .stage_media(
            &mut photo("read the repaired file", &[ID]),
            Some((Some(Box::new(image_profile())), "stub/m".into())),
        )
        .await
        .unwrap();
    assert_eq!(staged.len(), 1);
}

fn assert_link_warning(logs: &[LogEvent], fault: Fault) {
    let (message, kind) = match fault {
        Fault::Conflict | Fault::Malformed => ("refused a stored upload link", "link_refused"),
        Fault::Index | Fault::Object => ("could not read a stored upload link", "storage"),
        Fault::Namespace => return,
    };
    assert!(
        logs.iter().any(|log| log.message() == message
            && log.fields.get("kind").is_some_and(|value| value == kind)),
        "{fault:?}: {logs:?}"
    );
}

fn assert_refusal_logged(logs: &[LogEvent], message: &str, fault: Fault) {
    assert!(
        logs.iter().any(|event| event.message() == message
            && event
                .fields
                .get("error")
                .is_some_and(|error| error.contains(ID) && error.contains(fault.code()))),
        "{fault:?}: {logs:?}"
    );
}

fn assert_private(logs: &[LogEvent], forbidden: &[String], fault: Fault) {
    for event in logs {
        for (field, value) in &event.fields {
            for secret in forbidden {
                assert!(
                    !field.contains(secret) && !value.contains(secret),
                    "{fault:?} leaked private link evidence: {event:?}"
                );
            }
        }
    }
}
