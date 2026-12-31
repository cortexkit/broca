//! The store takes the rows and gives them back, in a session that starts at 1 and in one that
//! goes on after sealed messages. A picture is fetched when its row is stored.

use std::sync::Mutex;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::ToolOutputPart;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::codec::{put_one, put_req, Message as _};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{ImportReceipt, RunEnd, RunStart};
use broca_session_store::session::{ImportMedia, MediaError, Session, SessionError};
use futures::executor::block_on;

use super::generated::{chat, seen, Dice};
use super::own_rows::own_rows;
use super::*;
use crate::{restore_source, Converted, Fetch, MediumBytes};

fn run_start() -> Record {
    let mut body = Vec::new();
    put_req(&mut body, 1, false, &"import".to_owned());
    put_req(&mut body, 2, false, &ModelHandle::new("import", "import"));
    put_req(&mut body, 4, false, &0u32); // The default renderer version is omitted on disk.
    put_one(&mut body, 16, false, &5u32); // compaction_plan_version
    put_one(&mut body, 26, false, &true); // seeded
    let record = Record::RunStart(Box::new(RunStart::decode(&body).unwrap()));

    // The original seeded import fixture's encoded body.
    assert_eq!(
        record.encode_body().as_slice(),
        b"\x12\x06import\x22\x10\x12\x06import\x22\x06import\x80\x02\x05\xa0\x03\x01"
    );
    record
}

/// Store the page as the first messages of a session that starts at `first`, and read its rows.
async fn stored(page: &Converted, first: u64, tag_before: u64) -> Vec<Row> {
    let backend = MemoryBackend::default();
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "moved".into(),
    };
    let address = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[5; 32]).creating(Cipher::None);
    let create =
        Session::create_at_ordinal(&backend, address, triple, &key, false, first, tag_before);
    let mut session = create.await.unwrap();

    let mut records = vec![run_start()];
    let mut media = ImportMedia::default();
    for row in &page.rows {
        row.clone()
            .into_records("import", &mut records, &mut media)
            .unwrap();
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: "import".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    let ids = page
        .rows
        .iter()
        .map(|row| (row.facts.mid.clone(), row.facts.ordinal));
    let receipt = ImportReceipt {
        import_id: "import".into(),
        digest: "d".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: page.rows.len() as u64,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    };
    let prepared = session
        .prepare_import(&records, media, ids.collect(), &receipt, None)
        .await
        .unwrap();
    session
        .append_import_batch(&prepared, &prepared.records)
        .await
        .unwrap();

    let entries = session.entries(first, page.rows.len() + 1).await.unwrap();
    let mut rows = Vec::new();
    for (entry, row) in entries.into_iter().zip(&page.rows) {
        let mut media = Vec::new();
        for (block, content) in entry.message.content.iter().enumerate() {
            let named: Vec<_> = match content {
                ContentBlock::Media(reference) => vec![(None, reference)],
                ContentBlock::ToolResult(ToolResult {
                    output: ToolOutput::Parts { parts },
                    ..
                }) => {
                    let parts = parts.iter().zip(0..);
                    parts
                        .filter_map(|(part, at)| match part {
                            ToolOutputPart::Media { media } => Some((Some(at), media)),
                            ToolOutputPart::Text { .. } => None,
                        })
                        .collect()
                }
                _ => Vec::new(),
            };
            for (part, reference) in named {
                let named = session.named_media(&reference.sha256).await.unwrap();
                let bytes = match session.named_media_bytes(&named.unwrap()).await {
                    Ok(bytes) => bytes.into(),
                    Err(SessionError::Media(MediaError::Missing(_))) => {
                        MediumBytes::gone(reference.sha256.as_str(), reference.byte_size)
                    }
                    Err(error) => panic!("{error:?}"),
                };
                let given = row.media.iter();
                let mut given =
                    given.filter(|given| (given.block, given.part) == (block as u32, part));
                assert_eq!(bytes.is_gone(), given.next().unwrap().bytes.is_gone());
                media.push(RowMedium {
                    block: block as u32,
                    part,
                    bytes,
                });
            }
        }
        rows.push(Row {
            message: entry.message,
            facts: entry.state.facts.unwrap(),
            turn: entry.state.turn,
            media,
        });
    }
    rows
}

#[test]
fn a_session_takes_the_rows_and_gives_them_back() {
    for (first, tag_before) in [(1, 0), (901, 40)] {
        let mut dice = Dice(0x0901_2026 + first);
        let mut stored_chats = 0;
        for round in 0..150 {
            let mut chat = chat(&mut dice, false);
            for message in &mut chat {
                message.tag_base = message.tag_base.map(|tag| tag + tag_before);
                for part in &mut message.entry.parts {
                    part.tag = part.tag.map(|tag| tag + tag_before);
                }
            }
            // Some of the generated chats hold content that a row can't represent.
            let Ok(page) = own_rows(chat.clone(), first, tag_before) else {
                continue;
            };
            let rows = block_on(stored(&page, first, tag_before));
            assert_eq!(rows.len(), page.rows.len());
            for (read, row) in rows.iter().zip(&page.rows) {
                assert_eq!(read.message, row.message, "round {round}");
                assert_eq!(read.facts, row.facts, "round {round}");
                assert_eq!(read.turn, row.turn, "round {round}");
                assert_eq!(read.media, row.media, "round {round}");
            }
            let source = restore_source(&rows, &page.places).unwrap();
            assert_eq!(seen(&source), seen(&chat), "round {round}");
            stored_chats += 1;
        }
        assert!(stored_chats > 100, "{stored_chats}");
    }
}

/// The header of a PNG that is 3 pixels wide and 2 high.
fn png() -> Vec<u8> {
    let mut png = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
    png.extend([0, 0, 0, 3, 0, 0, 0, 2, 8, 6, 0, 0, 0]);
    png
}

/// A source that counts how often it is asked.
fn source(bytes: Vec<u8>) -> (Fetch, Arc<Mutex<Vec<String>>>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&asked);
    let fetch: Fetch = Arc::new(move |sha256| {
        log.lock().unwrap().push(sha256.to_owned());
        Ok(bytes.clone())
    });
    (fetch, asked)
}

#[test]
fn a_picture_is_fetched_when_its_row_is_stored() {
    let held = MediumBytes::from(png());
    let digest = held.sha256();
    let (fetch, asked) = source(png());
    let shown = |bytes: MediumBytes, size: Option<(u64, u64)>| {
        let mut file = FileMedia::inline("image/png", Some(png().len() as u64));
        (file.width, file.height) = (size.map(|size| size.0), size.map(|size| size.1));
        let item = AttachmentItem::File(file.clone());
        let tool = done("a", "a picture").with_attachments(vec![Attachment::new("shot", item)]);
        let mut reply = row(
            1,
            0,
            Role::Assistant,
            vec![
                call("0", tool).with_tag(1),
                Part::new("1", PartBody::File(file)),
            ],
        );
        reply.results_inline = true;
        for (part, attachment) in [("0", Some("shot".to_owned())), ("1", None)] {
            reply.media.push(Medium {
                part: part.into(),
                attachment,
                mime: "image/png".into(),
                bytes: bytes.clone(),
            });
        }
        reply
    };
    let fetched = MediumBytes::fetched(digest.as_str(), held.size(), fetch.clone());
    let page = own_rows(vec![shown(fetched.clone(), Some((3, 2)))], 1, 0).unwrap();
    assert!(
        asked.lock().unwrap().is_empty(),
        "converting reads no bytes"
    );
    assert_eq!(page.rows[1].media[0].part, Some(1));
    let rows = block_on(stored(&page, 1, 0));
    assert_eq!(*asked.lock().unwrap(), [digest.clone(), digest.clone()]);
    let whole = own_rows(vec![shown(held.clone(), Some((3, 2)))], 1, 0).unwrap();
    for (row, held) in rows.iter().zip(&whole.rows) {
        assert_eq!((&row.message, &row.media), (&held.message, &held.media));
    }

    // Without a known size the picture is looked at, and the same is stored.
    let page = own_rows(vec![shown(fetched, None)], 1, 0).unwrap();
    assert_eq!(asked.lock().unwrap().len(), 4);
    assert_eq!(page.rows[1].message, whole.rows[1].message);

    // Other bytes than the digest names are never stored.
    let wrong = MediumBytes::fetched("0".repeat(64), held.size(), fetch);
    let page = own_rows(vec![shown(wrong, Some((3, 2)))], 1, 0).unwrap();
    let (mut records, mut media) = (Vec::new(), ImportMedia::default());
    let row = page.rows[0].clone();
    let refused = row
        .into_records("import", &mut records, &mut media)
        .unwrap_err();
    assert!(
        matches!(refused, ConvertError::Media { ordinal: 1, .. }),
        "{refused}"
    );
    assert!(records.is_empty());
}

/// A picture that somebody deleted from the harness's own files. Its message is stored with the
/// reference alone and comes back as it was, and the pictures beside it keep their bytes.
#[test]
fn a_picture_that_is_gone_leaves_its_reference() {
    let digest = |bytes: &[u8]| MediumBytes::from(bytes.to_vec()).sha256();
    let lost = |size: Option<(u64, u64)>| {
        let mut file = FileMedia::inline("image/png", Some(4321));
        (file.width, file.height) = (size.map(|size| size.0), size.map(|size| size.1));
        file
    };
    let gone = MediumBytes::gone(digest(b"deleted"), 4321);
    assert!(gone.read().is_err());
    for size in [Some((3, 2)), None] {
        let mut kept = FileMedia::inline("image/png", Some(png().len() as u64));
        (kept.width, kept.height) = (Some(3), Some(2));
        let files = [("0", lost(size), gone.clone()), ("1", kept, png().into())];
        let parts = files.iter();
        let parts = parts.map(|(id, file, _)| Part::new(*id, PartBody::File(file.clone())));
        let mut asked = row(1, 0, Role::User, parts.collect());
        asked.media = files
            .map(|(part, _, bytes)| Medium {
                part: part.into(),
                attachment: None,
                mime: "image/png".into(),
                bytes,
            })
            .into();
        let page = own_rows(vec![asked.clone()], 1, 0).unwrap();
        let rows = block_on(stored(&page, 1, 0));
        assert_eq!(rows[0].message, page.rows[0].message, "{size:?}");
        let ContentBlock::Media(reference) = &rows[0].message.content[0] else {
            panic!("{:?}", rows[0].message);
        };
        assert_eq!(
            (&*reference.sha256, reference.byte_size),
            (&*gone.sha256(), 4321)
        );
        assert_eq!(
            reference.width.zip(reference.height),
            size.map(|(w, h)| (w as u32, h as u32))
        );
        assert_eq!(reference.mime, "image/png");
        let bytes: Vec<_> = rows[0]
            .media
            .iter()
            .map(|medium| medium.bytes.is_gone())
            .collect();
        assert_eq!(bytes, [true, false]);
        let source = restore_source(&rows, &page.places).unwrap();
        assert_eq!(seen(&source), seen(&[asked]), "{size:?}");
    }
}
