use super::*;
use crate::backend::LocalBackend;
use crate::session::tests::{publication::Snapshot, selected_turn_append::selected};
use crate::session::Carry;
use broca_records::floor::{PREPAID_REFUSAL_FEATURE, SELECTED_TURN_FEATURE};

cipher_tests!(
    mixed_private_writers_reject_a_later_malformed_record_before_writing,
    mixed_private_media_mismatch_is_atomic_and_the_corrected_append_survives_a_checkpoint,
);

struct Root(std::path::PathBuf);

impl Root {
    fn new() -> Self {
        let label = hex(&crate::keys::random_id().0);
        Self(broca_test_support::scratch_root().join(format!("private-media-{label}")))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

fn marked(mut record: Record) -> Record {
    match &mut record {
        Record::RunStart(start) => start.refuse_spend_limit = Some(true),
        Record::QueuedSend(send) => send.refuse_spend_limit = Some(true),
        _ => unreachable!(),
    }
    record
}

fn selected_with(value: bool) -> Record {
    let Record::QueuedSend(mut send) = selected("selected") else {
        unreachable!();
    };
    if !value {
        send.replaces_send_id = Some(String::new());
    }
    Record::QueuedSend(send)
}

fn photo(run: &str, images: &[&[u8]]) -> Record {
    let Record::Input(mut photo) = input(run, "pictures") else {
        unreachable!();
    };
    photo.message = photo_message("pictures", images).into();
    Record::Input(photo)
}

fn mixed_private_writers_reject_a_later_malformed_record_before_writing(cipher: Cipher) {
    #[derive(Debug, Clone, Copy)]
    enum Writer {
        Append,
        Seal,
        ToolMedia,
        InputMedia,
        Import,
    }

    block_on(async {
        let images = [b"fixture image".as_slice()];
        for writer in [
            Writer::Append,
            Writer::Seal,
            Writer::ToolMedia,
            Writer::InputMedia,
            Writer::Import,
        ] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut records = match writer {
                Writer::Append | Writer::Seal => vec![marked(queued("marked", &[]))],
                Writer::InputMedia | Writer::Import => {
                    let mut start = marked(start("r", "send-key"));
                    if let (Writer::Import, Record::RunStart(start)) = (writer, &mut start) {
                        start.seeded = Some(true);
                    }
                    let mid = session.message_id(2);
                    vec![start, photo("r", &images), facts(1, mid)]
                }
                Writer::ToolMedia => {
                    let mid = session.message_id(2);
                    session
                        .append(
                            &[start("r", "send-key"), input("r", "photos"), facts(1, mid)],
                            true,
                        )
                        .await
                        .unwrap();
                    let mid = session.message_id(1);
                    session
                        .append(&[assistant("r", vec![call("c")]), facts(2, mid)], true)
                        .await
                        .unwrap();
                    vec![marked(queued("marked", &[])), reply("r", "c", &images)]
                }
            };
            let before = Snapshot::read(&session, &root.0).await;
            // Repeat exactly the same writer call with only the malformed selection corrected.
            for valid in [false, true] {
                records.push(selected_with(valid));
                let result = match writer {
                    Writer::Append => session.append(&records, true).await.map(|_| ()),
                    Writer::Seal => session
                        .seal_carrying(
                            None,
                            &Carry {
                                records: &records,
                                ..Carry::default()
                            },
                            42,
                        )
                        .await
                        .map(|_| ()),
                    Writer::ToolMedia => session
                        .append_media(&records, parts(1, &images), true)
                        .await
                        .map(|_| ()),
                    Writer::InputMedia => session
                        .append_input_media(&records, blocks(1, 0, &images), true)
                        .await
                        .map(|_| ()),
                    Writer::Import => session
                        .prepare_import_without_receipt(&records, blocks(1, 0, &images), Vec::new())
                        .await
                        .map(|_| ()),
                };
                if valid {
                    result.unwrap_or_else(|error| panic!("{writer:?}: {error:?}"));
                } else {
                    assert!(
                        matches!(result, Err(SessionError::Fold(ref why)) if why.contains("InvalidSelectedTurn")),
                        "{writer:?}: {result:?}"
                    );
                    assert_eq!(
                        Snapshot::read(&session, &root.0).await,
                        before,
                        "{writer:?}"
                    );
                }
                records.pop();
            }
        }
    });
}

fn mixed_private_media_mismatch_is_atomic_and_the_corrected_append_survives_a_checkpoint(
    cipher: Cipher,
) {
    block_on(async {
        for (fenced, mode) in [(false, true), (false, false), (true, true)] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            if fenced {
                session
                    .append(&[marked(queued("earlier", &[]))], true)
                    .await
                    .unwrap();
            }
            assert_eq!(session.head().names(PREPAID_REFUSAL_FEATURE), fenced);

            let selection = selected("selected");
            let selection = if mode { marked(selection) } else { selection };
            for images in [
                &[b"first".as_slice()][..],
                &[b"first".as_slice(), b"second"][..],
            ] {
                let mut mismatch = images.to_vec();
                *mismatch.last_mut().unwrap() = b"wrong";
                let mid = session.message_id(2);
                let records = [
                    start("r", "send-key"),
                    photo("r", images),
                    facts(1, mid),
                    selection.clone(),
                ];
                let before = Snapshot::read(&session, &root.0).await;
                let corrupt = session
                    .append_input_media(&records, blocks(1, 0, &mismatch), true)
                    .await;
                assert!(
                    matches!(corrupt, Err(SessionError::Media(MediaError::Mismatch { record: 1, part }))
                    if part == images.len()),
                    "{corrupt:?}"
                );
                assert_eq!(Snapshot::read(&session, &root.0).await, before);

                let corrupt = session
                    .prepare_import_without_receipt(&records, blocks(1, 0, &mismatch), Vec::new())
                    .await;
                assert!(
                    matches!(corrupt, Err(SessionError::Media(MediaError::Mismatch { record: 1, part }))
                    if part == images.len())
                );
                assert_eq!(Snapshot::read(&session, &root.0).await, before);
            }

            let images = [b"first".as_slice(), b"second".as_slice()];
            let mid = session.message_id(2);
            session
                .append(
                    &[start("r", "send-key"), input("r", "photos"), facts(1, mid)],
                    true,
                )
                .await
                .unwrap();
            let mid = session.message_id(1);
            session
                .append(&[assistant("r", vec![call("c")]), facts(2, mid)], true)
                .await
                .unwrap();
            let before = Snapshot::read(&session, &root.0).await;
            let records = [selection, reply("r", "c", &images)];
            let refused = session
                .append_media(&records, parts(1, &[images[0], b"wrong"]), true)
                .await;
            assert!(matches!(
                refused,
                Err(SessionError::Media(MediaError::Mismatch {
                    record: 1,
                    part: 2
                }))
            ));
            assert_eq!(Snapshot::read(&session, &root.0).await, before);

            let (_, written) = session
                .append_media(&records, parts(1, &images), true)
                .await
                .unwrap();
            assert_eq!(objects_of(&written[1]).len(), 2);
            session.seal(None, 42).await.unwrap();
            session.close().await.unwrap();
            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(session.head().names(SELECTED_TURN_FEATURE));
            assert_eq!(session.head().names(PREPAID_REFUSAL_FEATURE), mode);
            let pending = session
                .operations
                .queue
                .iter()
                .find(|entry| entry.submission_id == "selected")
                .unwrap();
            assert_eq!(pending.selected_turn, Some(true));
            assert_eq!(pending.refuse_spend_limit, mode.then_some(true));
        }
    });
}
