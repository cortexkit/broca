use broca_protocol::json::Json;
use serde_json::{json, Value};

use crate::idindex::{self, Entry, IdKind, IndexPages, IndexRoot};
use crate::session::{UploadLink, UploadLinkLookup};
use crate::upload_link::tests_support::CHECKED_RECORDS;

use super::*;

cipher_tests!(
    upload_link_acceptance_paths_and_entry_shapes,
    upload_link_conflicts_refuse_across_open_and_sealed_records,
    upload_link_index_reads_only_named_records_and_surfaces_damage,
);

const MAX: u64 = 32;
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn tag(n: u16) -> String {
    format!("{n:064x}")
}

fn good(n: u16) -> Value {
    json!({"tag": tag(n), "sha256": DIGEST, "bytes": MAX, "mime": "image/jpeg"})
}

fn found() -> UploadLinkLookup {
    UploadLinkLookup::Found(UploadLink {
        sha256: DIGEST.into(),
        bytes: MAX,
        mime: "image/jpeg".into(),
    })
}

fn direct(run: &str, data: Vec<Value>, seeded: Option<bool>, submission: Option<&str>) -> Record {
    let Record::RunStart(mut start) = start(run, &format!("send-{run}")) else {
        unreachable!()
    };
    start.run_choices = Some(json!({"record": {"uploads": data}}));
    start.seeded = seeded;
    start.submission_id = submission.map(str::to_owned);
    Record::RunStart(start)
}

fn queued_with_links(submission: &str, data: Vec<Value>) -> Record {
    let Record::QueuedSend(mut send) = queued(submission, &[]) else {
        unreachable!()
    };
    send.receipt = Some(Json::from_value(&json!({"uploads": data})));
    Record::QueuedSend(send)
}

fn steer_with_links(data: Vec<Value>) -> Record {
    Record::Steer(Steer {
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
        input: vec![photo_message("look", &[])],
        written_at_ms: None,
        tags_v1: None,
        receipt: Some(Json::from_value(&json!({"uploads": data}))),
        message_marks: None,
    })
}

fn changed(n: u16, field: &str, value: Value) -> Value {
    let mut entry = good(n);
    entry[field] = value;
    entry
}

fn upload_link_acceptance_paths_and_entry_shapes(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut missing_mime = good(23);
        missing_mime.as_object_mut().unwrap().remove("mime");
        session
            .append(
                &[
                    direct("direct", vec![good(1), good(1), good(2)], Some(false), None),
                    steer_with_links(vec![good(3)]),
                    end("direct"),
                    direct(
                        "seed",
                        vec![good(4), changed(1, "mime", json!("seed-mime"))],
                        Some(true),
                        None,
                    ),
                    end("seed"),
                    queued_with_links(
                        "accepted",
                        vec![
                            good(5),
                            changed(10, "bytes", json!(0)),
                            changed(11, "bytes", json!(MAX + 1)),
                            changed(12, "bytes", json!(1.5)),
                            changed(13, "bytes", json!(-1)),
                            changed(14, "bytes", json!("1")),
                            changed(15, "sha256", json!("A".repeat(64))),
                            changed(16, "sha256", json!("a".repeat(63))),
                            changed(17, "sha256", json!("g".repeat(64))),
                            changed(18, "mime", json!("")),
                            changed(19, "mime", json!(true)),
                            changed(20, "unexpected", json!(null)),
                            changed(21, "tag", json!("A".repeat(64))),
                            changed(22, "tag", json!(27)),
                            missing_mime,
                            Value::Null,
                            json!([good(24)]),
                            changed(25, "bytes", json!(1)),
                            good(26),
                            changed(26, "mime", json!("image/png")),
                            good(27),
                            changed(27, "bytes", Value::Null),
                        ],
                    ),
                    direct(
                        "drained",
                        vec![good(6), changed(5, "mime", json!("drain-mime"))],
                        None,
                        Some("accepted"),
                    ),
                    end("drained"),
                ],
                true,
            )
            .await
            .unwrap();

        async fn check(session: &Session<&MemoryBackend>) {
            for n in [1, 2, 3, 5] {
                assert_eq!(
                    session.upload_link(&tag(n), MAX).await.unwrap(),
                    found(),
                    "tag {n}"
                );
            }
            for n in [4, 6, 21, 22, 24] {
                assert_eq!(
                    session.upload_link(&tag(n), MAX).await.unwrap(),
                    UploadLinkLookup::Absent,
                    "tag {n}"
                );
                assert!(session
                    .find_id(IdKind::UploadTag, &tag(n))
                    .await
                    .unwrap()
                    .is_empty());
            }
            for n in (10..=20).chain([23, 26, 27]) {
                assert_eq!(
                    session.upload_link(&tag(n), MAX).await.unwrap(),
                    UploadLinkLookup::Refused,
                    "tag {n}"
                );
                assert_eq!(
                    session
                        .find_id(IdKind::UploadTag, &tag(n))
                        .await
                        .unwrap()
                        .len(),
                    1
                );
            }
            let UploadLinkLookup::Found(link) = session.upload_link(&tag(25), 1).await.unwrap()
            else {
                panic!("one byte is allowed")
            };
            assert_eq!(link.bytes, 1);
            assert_eq!(
                session.upload_link(&tag(1), MAX - 1).await.unwrap(),
                UploadLinkLookup::Refused
            );
        }

        check(&session).await;
        session.seal(None, 0).await.unwrap();
        check(&session).await;
        session.close().await.unwrap();
        check(
            &Session::view(&backend, addr(), &triple(), &key)
                .await
                .unwrap(),
        )
        .await;
    });
}

fn upload_link_conflicts_refuse_across_open_and_sealed_records(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (field, different) in [
            ("mime", json!("image/png")),
            ("sha256", json!("f".repeat(64))),
            ("bytes", json!(1)),
            ("bytes", Value::Null),
        ] {
            for seal_between in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = Session::create(&backend, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session
                    .append(&[queued_with_links("first", vec![good(1), good(2)])], true)
                    .await
                    .unwrap();
                assert_eq!(session.upload_link(&tag(1), MAX).await.unwrap(), found());
                if seal_between {
                    session.seal(None, 0).await.unwrap();
                }
                // Include an equal pair under another tag in the very same two records.
                session
                    .append(
                        &[queued_with_links(
                            "second",
                            vec![changed(1, field, different.clone()), good(2)],
                        )],
                        true,
                    )
                    .await
                    .unwrap();
                backend.trace_object_reads();
                assert_eq!(
                    session.upload_link(&tag(1), MAX).await.unwrap(),
                    UploadLinkLookup::Refused,
                    "{field}, split={seal_between}"
                );
                assert_eq!(session.upload_link(&tag(2), MAX).await.unwrap(), found());
                assert!(backend
                    .take_object_read_trace()
                    .iter()
                    .all(|read| !read.name.contains("/a/")));
                session.seal(None, 0).await.unwrap();
                session.close().await.unwrap();
                let reopened = Session::view(&backend, addr(), &triple(), &key)
                    .await
                    .unwrap();
                assert_eq!(
                    reopened.upload_link(&tag(1), MAX).await.unwrap(),
                    UploadLinkLookup::Refused
                );
                assert_eq!(reopened.upload_link(&tag(2), MAX).await.unwrap(), found());
            }
        }
    });
}

fn upload_link_index_reads_only_named_records_and_surfaces_damage(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let target = session
            .append(&[queued_with_links("target", vec![good(1)])], true)
            .await
            .unwrap();
        session
            .append(&[queued_with_links("neighbor", vec![good(2)])], true)
            .await
            .unwrap();
        let log_reads = backend.log_reads();
        backend.trace_object_reads();
        CHECKED_RECORDS.set(0);
        assert_eq!(
            session.upload_link(&tag(9), MAX).await.unwrap(),
            UploadLinkLookup::Absent
        );
        assert_eq!(
            CHECKED_RECORDS.get(),
            0,
            "an open miss checks no records, even in memory"
        );
        assert_eq!(session.upload_link(&tag(1), MAX).await.unwrap(), found());
        assert_eq!(
            CHECKED_RECORDS.get(),
            2,
            "exact check and typed read of the one named record"
        );
        assert_eq!(backend.log_reads(), log_reads);
        assert!(backend.take_object_read_trace().is_empty());

        let first = session.seal(None, 0).await.unwrap();
        session
            .append(&[queued_with_links("later", vec![good(3)])], true)
            .await
            .unwrap();
        let later = session.seal(None, 0).await.unwrap();
        session.close().await.unwrap();
        let mut reopened = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let later_ledger = format!("{}/l", hex(&later.change.0));
        backend.set_object(&addr(), &later_ledger, b"unreadable".to_vec());
        let first_ledger = format!("{}/l", hex(&first.change.0));

        let log_reads = backend.log_reads();
        CHECKED_RECORDS.set(0);
        backend.trace_object_reads();
        assert_eq!(
            reopened.upload_link(&tag(9), MAX).await.unwrap(),
            UploadLinkLookup::Absent
        );
        assert_eq!(CHECKED_RECORDS.get(), 0, "a sealed miss checks no records");
        let reads = backend.take_object_read_trace();
        assert!(!reads.is_empty());
        assert!(reads.iter().all(|read| read
            .name
            .split('/')
            .nth(1)
            .is_some_and(|path| path.starts_with('i'))));
        assert_eq!(backend.log_reads(), log_reads);

        backend.trace_object_reads();
        assert_eq!(reopened.upload_link(&tag(1), MAX).await.unwrap(), found());
        assert_eq!(CHECKED_RECORDS.get(), 2);
        let reads = backend.take_object_read_trace();
        assert!(reads.iter().any(|read| read.name == first_ledger));
        assert!(reads
            .iter()
            .all(|read| read.name != later_ledger && !read.name.contains("/a/")));
        assert!(
            reopened.upload_link(&tag(3), MAX).await.is_err(),
            "a named record must be readable"
        );

        // Put a real record's sequence under another tag's hash to simulate an index collision.
        let id_key = idindex::hash_key(&reopened.key);
        let frame_key = reopened.key.frame_key();
        let address = addr();
        let pages = IndexPages {
            backend: &&backend,
            addr: &address,
            session: reopened.head().session_id,
            key: &frame_key,
        };
        let at = reopened.head_version();
        let collision = pages
            .update(
                IndexRoot::default(),
                vec![Entry {
                    hash: idindex::id_hash(&id_key, IdKind::UploadTag, &tag(9)),
                    seq: target,
                }],
                "synthetic-index",
                at,
            )
            .await
            .unwrap();
        pages
            .write("synthetic-index/ix", &collision.root, at)
            .await
            .unwrap();
        // A cloned reader with the deliberately planted index root still rechecks the exact tag.
        reopened.0.head.id_index = Some("synthetic-index/ix".into());
        CHECKED_RECORDS.set(0);
        assert_eq!(
            reopened.upload_link(&tag(9), MAX).await.unwrap(),
            UploadLinkLookup::Absent
        );
        assert_eq!(CHECKED_RECORDS.get(), 1);
        backend.set_object(&addr(), "synthetic-index/ix", b"damaged".to_vec());
        assert!(matches!(
            reopened.upload_link(&tag(9), MAX).await,
            Err(SessionError::Index(_))
        ));
    });
}
