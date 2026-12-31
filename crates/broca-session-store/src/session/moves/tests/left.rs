//! Exports of a session that was left, and what a store holds already of one that arrives.

use super::*;
use crate::codec::DecodeErrorKind;
use crate::record::{Assistant, EntryFacts};
use broca_records::move_fence::left::{Left, LeftSession};

fn deployment() -> DeploymentKey {
    DeploymentKey::new(7, &[4; 32])
}

fn mark(incarnation: &Id128) -> Left {
    Left::new(
        LeftSession {
            project_root: triple().project_root,
            harness: triple().harness,
            session: triple().session,
        },
        "move-one",
        "leave-one",
        1_700_000_000_000,
        hex(&incarnation.0),
        true,
    )
}

fn facts(mid: String) -> Record {
    let placed = input("facts", "facts");
    let facts = crate::placement::entry_facts(&placed, 1, mid, Some(1), 0, false);
    Record::EntryFacts(std::sync::Arc::new(facts))
}

fn input(run: &str, text: &str) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement: Placement::RunInput,
        message: std::sync::Arc::new(Message::new(
            Role::User,
            vec![ContentBlock::Text { text: text.into() }],
        )),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

/// A reply with reasoning that the provider signed.
fn signed_reply(run: &str) -> Record {
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: 1,
        provider_message_id: broca_protocol::ids::MessageId(format!("reply-{run}")),
        message: std::sync::Arc::new(Message::assistant_from(
            vec![
                ContentBlock::Reasoning {
                    text: "visible reasoning".into(),
                    signature: Some("the provider's signature".into()),
                },
                ContentBlock::Text {
                    text: "answered".into(),
                },
            ],
            broca_protocol::request::ModelHandle::new("p", "m"),
        )),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        tags_v1: None,
        budget_finalize: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

fn start(run: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: run.into(),
        send_id: Some(format!("send-{run}")),
        ..fixture_run_start(Vec::new())
    }))
}

fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// Adds the message `ordinal`, a run of its own, and returns the message's id.
async fn said(session: &mut Session<&LocalBackend>, run: &str, ordinal: u64) -> String {
    let mid = session.message_id(2);
    let Record::EntryFacts(placed) = facts(mid.clone()) else {
        unreachable!()
    };
    let placed = EntryFacts {
        ordinal,
        ..EntryFacts::clone(&placed)
    };
    let records = [
        start(run),
        input(run, &format!("said in {run}")),
        Record::EntryFacts(std::sync::Arc::new(placed)),
        end(run),
    ];
    session.append(&records, true).await.unwrap();
    mid
}

async fn open(store: &LocalBackend) -> Session<&LocalBackend> {
    Session::load(store, addr(), &triple(), &deployment())
        .await
        .unwrap()
}

async fn export(store: &LocalBackend) -> Export {
    let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
    Export::pinned(store, &addr(), version, "durable", &deployment())
        .await
        .unwrap()
}

/// The session of `from` in a second store, as a finished move left it there and here.
async fn moved(from: &LocalBackend, to: &Root) -> LocalBackend {
    let export = export(from).await;
    let staging = Root::new();
    export
        .stage(&staging.0, &addr(), &deployment())
        .await
        .unwrap();
    export
        .activate(&staging.0, &to.0, &addr(), &deployment(), &to.0)
        .unwrap();
    let (_, version) = from.read_head(&addr()).await.unwrap().unwrap();
    freeze(from, &addr(), version, "cut", &deployment())
        .await
        .unwrap();
    release(from, &addr(), "cut", "receiver", None, &deployment())
        .await
        .unwrap();
    LocalBackend::new(&to.0)
}

async fn held(store: &LocalBackend) -> Export {
    Export::held(store, &addr(), "durable", &deployment())
        .await
        .unwrap()
        .unwrap()
}

/// A stream without the mark keeps its bytes, and a build that doesn't know the member refuses
/// one that has it: it would otherwise install a session that runs again.
#[test]
fn an_older_reader_refuses_a_header_that_says_the_session_was_left() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousHeader {
            1 req triple: SessionTriple,
            2 req class: String,
            3 req cipher: Cipher,
            4 opt deployment_key: u16,
        }
    }
    let mut header = Header {
        triple: triple(),
        class: "durable".into(),
        cipher: Cipher::XChaCha20Poly1305,
        deployment_key: Some(7),
        left: None,
    };
    let previous = PreviousHeader {
        triple: triple(),
        class: "durable".into(),
        cipher: Cipher::XChaCha20Poly1305,
        deployment_key: Some(7),
    };
    assert_eq!(header.encode(), previous.encode());

    header.left = Some(LeftMark::of(&mark(&Id128([3; 16]))).unwrap());
    let bytes = header.encode();
    assert_eq!(Header::decode(&bytes).unwrap(), header);
    assert_eq!(
        PreviousHeader::decode(&bytes).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 5 }
    );
}

#[test]
fn the_mark_travels_with_a_session_that_was_left_and_names_only_that_one() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let session = history(&store, &deployment()).await;
        let incarnation = session.head().incarnation;
        drop(session);
        let plain = export(&store).await;
        let files = plain.files.clone();
        let left = plain
            .left(&mark(&incarnation), &addr(), &deployment())
            .unwrap();
        assert_eq!(left.files, files);
        let read = Export::decode(&left.encode(), &addr(), &deployment()).unwrap();
        let (head, _) = read.head(&addr(), &deployment()).unwrap();
        let carried = read.header.left.unwrap();
        assert_eq!(carried.mark(&head), mark(&incarnation));

        let other = export(&store)
            .await
            .left(&mark(&Id128([9; 16])), &addr(), &deployment());
        assert!(matches!(other, Err(Error::Invalid(_))));
    });
}

/// A copy that stayed behind when its session moved away is an older state of what comes back,
/// whatever was sealed or undone meanwhile.
#[test]
fn a_session_continues_the_copy_it_left_behind() {
    block_on(async {
        let (here, there) = (Root::new(), Root::new());
        let store = LocalBackend::new(&here.0);
        let mut session = history(&store, &deployment()).await;
        let kept = said(&mut session, "one", 2).await;
        said(&mut session, "two", 3).await;
        session.close().await.unwrap();
        let away = moved(&store, &there).await;
        let before = held(&store).await;
        let same = export(&away).await;
        assert!(same
            .continues(&before, &addr(), &deployment())
            .await
            .unwrap());

        let mut session = open(&away).await;
        said(&mut session, "three", 4).await;
        session.seal(None, 200).await.unwrap();
        session.close().await.unwrap();
        let later = export(&away).await;
        assert!(later
            .continues(&before, &addr(), &deployment())
            .await
            .unwrap());
        // The other way round, a record is missing.
        assert!(!before
            .continues(&later, &addr(), &deployment())
            .await
            .unwrap());

        let mut session = open(&away).await;
        let resend = vec![
            start("again"),
            input("again", "edited"),
            facts(String::new()),
        ];
        session.revert(&kept, resend, None, 300).await.unwrap();
        session.close().await.unwrap();
        let undone = export(&away).await;
        assert!(undone
            .continues(&before, &addr(), &deployment())
            .await
            .unwrap());
        assert!(!undone
            .files
            .iter()
            .all(|(path, bytes)| later.files.get(path) == Some(bytes)));
    });
}

/// The other computer compacted the chat: its cut took the provider's signature out of a reply
/// that the copy here still has whole.
#[test]
fn a_session_continues_the_copy_it_left_behind_after_a_cut_took_a_signature() {
    block_on(async {
        let (here, there) = (Root::new(), Root::new());
        let store = LocalBackend::new(&here.0);
        let mut session = history(&store, &deployment()).await;
        let answered = [
            start("one"),
            input("one", "asked"),
            signed_reply("one"),
            end("one"),
        ];
        session.append(&answered, true).await.unwrap();
        session.close().await.unwrap();
        let away = moved(&store, &there).await;
        let before = held(&store).await;

        let mut session = open(&away).await;
        let next = [start("two"), input("two", "asked again"), end("two")];
        let first = session.append(&next, true).await.unwrap();
        session.seal(Some(first + 1), 200).await.unwrap();
        let stored = session.records_from(0).await.unwrap();
        let reply = stored.iter().find_map(|(_, record)| match record {
            Record::Assistant(reply) => Some(reply),
            _ => None,
        });
        assert_eq!(reply.unwrap().pruned.len(), 1, "the cut kept the signature");
        session.close().await.unwrap();

        let returning = export(&away).await;
        assert!(returning
            .continues(&before, &addr(), &deployment())
            .await
            .unwrap());
        assert!(!before
            .continues(&returning, &addr(), &deployment())
            .await
            .unwrap());
    });
}

#[test]
fn a_session_that_went_another_way_or_is_another_one_does_not_continue_the_copy() {
    block_on(async {
        let (here, there) = (Root::new(), Root::new());
        let store = LocalBackend::new(&here.0);
        history(&store, &deployment()).await.close().await.unwrap();
        // The same session, at the same place, in both stores.
        let away = moved(&store, &there).await;
        let (stored, at) = store.read_stored_head(&addr()).unwrap().unwrap();
        let (mut head, key) = head::open(&stored, &deployment()).unwrap();
        head.residence = Residence::Local(());
        store
            .write_head(&addr(), &head::seal(&head, &key), Some(at), at + 1)
            .await
            .unwrap();
        for (store, run) in [(&store, "here"), (&away, "there")] {
            let mut session = open(store).await;
            said(&mut session, run, 2).await;
            session.close().await.unwrap();
        }
        let arriving = export(&away).await;
        assert!(!arriving
            .continues(&held(&store).await, &addr(), &deployment())
            .await
            .unwrap());

        let other = Root::new();
        let store = LocalBackend::new(&other.0);
        history(&store, &deployment()).await.close().await.unwrap();
        assert!(!arriving
            .continues(&held(&store).await, &addr(), &deployment())
            .await
            .unwrap());
    });
}

#[test]
fn a_session_in_the_middle_of_a_move_is_not_compared() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        assert!(Export::held(&store, &addr(), "durable", &deployment())
            .await
            .unwrap()
            .is_none());
        history(&store, &deployment()).await.close().await.unwrap();
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        freeze(&store, &addr(), version, "cut", &deployment())
            .await
            .unwrap();
        assert!(matches!(
            Export::held(&store, &addr(), "durable", &deployment()).await,
            Err(Error::Unsettled)
        ));
    });
}
