//! Handing a frozen chat's messages in use to another runner: the export, the pages, and what
//! makes them end.

use super::*;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
use crate::move_package::tests::decoded;
use crate::registry::exporting::{PackageError, Page};
use crate::store_import::{RecordExportCommand, StoreCommand, StoreOutcome};
use broca_protocol::content::{ToolOutput, ToolOutputPart};
use broca_session_store::codec::hex;
use broca_session_store::record::{HarnessPackage, HarnessThawed};
use broca_session_store::session::{NewInputMedia, NewMedia};
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::harness_move::{Attachment, Entry, Part, ResultPart};
use cortexkit_role_llm_runner::sealed::{ExportAnswer, ExportRequest};
use serde_json::json;
use sha2::{Digest as _, Sha256};

#[path = "exporting/marked.rs"]
mod marked;

const READER: &str = "other-runner";

pub(super) fn picture() -> Vec<u8> {
    let mut bytes = b"%PDF-1.7\n".to_vec();
    bytes.extend((0..5_000u32).flat_map(u32::to_le_bytes));
    bytes
}

/// A session like [`seed_chat`]'s, whose fourth message shows [`picture`].
pub(super) async fn seed(rig: &Rig, key: &BindIdentity) -> PartRef {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    let mut records = vec![started("r1", None)];
    records.extend((1..=3).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    session.append(&records, true).await.unwrap();
    let mut last = user_message(4, 3);
    let bytes = picture();
    let Record::Input(input) = &mut last[0] else {
        unreachable!("a message starts with its input");
    };
    let reference = broca_core::media_validation::validate_media(&bytes, "application/pdf");
    Arc::make_mut(&mut input.message)
        .content
        .push(ContentBlock::Media(reference.unwrap()));
    let medium = NewInputMedia {
        record: 0,
        message: 0,
        block: 1,
        part: None,
        bytes,
    };
    session
        .append_input_media(&last, vec![medium], true)
        .await
        .unwrap();
    session
        .append(&[store_end("r1", ENDED_MS), store_billed("r1")], true)
        .await
        .unwrap();
    session
        .seal_at_entry(4, &Carry::default(), ENDED_MS)
        .await
        .unwrap()
        .expect("three messages are sealed");
    session.append(&[freeze()], true).await.unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    part
}

fn request(request_key: &str) -> ExportRequest {
    let mut request =
        ExportRequest::new(MOVE.into(), "m4".into(), READER.into(), request_key.into());
    request.sealed = true;
    request
}

/// An executor of a runner under another module id, as another build could be configured.
struct Renamed;

#[async_trait::async_trait]
impl RunExecutor for Renamed {
    fn runner_module(&self) -> &str {
        "renamed"
    }
}

impl Rig {
    async fn export_as(
        &self,
        key: &BindIdentity,
        principal: Option<&BindPrincipal>,
        request: &ExportRequest,
    ) -> Result<ExportAnswer, PackageError> {
        self.registry
            .export_session(key, principal, &SendScope::Internal, request)
            .await
    }

    async fn export(&self, key: &BindIdentity, request_key: &str) -> ExportAnswer {
        self.export_as(key, Some(&owner()), &request(request_key))
            .await
            .unwrap()
    }

    async fn page_as(
        &self,
        principal: &BindPrincipal,
        package_id: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Page, PackageError> {
        let scope = SendScope::Internal;
        self.registry
            .package_page(Some(principal), &scope, package_id, offset, limit)
            .await
    }

    async fn page(&self, package_id: &str) -> Result<Page, PackageError> {
        self.page_as(&module(READER), package_id, 0, 100).await
    }

    async fn release_package(
        &self,
        principal: &BindPrincipal,
        package_id: &str,
    ) -> Result<(), PackageError> {
        self.registry
            .release_package(Some(principal), &SendScope::Internal, package_id)
            .await
    }

    /// The whole package as its reader gets it.
    async fn package(&self, answer: &ExportAnswer) -> (serde_json::Value, Vec<Entry>) {
        let reader = module(READER);
        let mut bytes = Vec::new();
        let mut offset = Some(0);
        while let Some(at) = offset {
            let page = self.page_as(&reader, &answer.package_id, at, 700).await;
            let page = page.unwrap();
            bytes.extend(page.bytes);
            offset = page.next_offset;
        }
        assert_eq!(bytes.len() as u64, answer.bytes);
        assert_eq!(hex(&Sha256::digest(&bytes)), answer.sha256);
        let (header, entries) = decoded(&bytes);
        assert_eq!(entries.len() as u64, answer.entries);
        (header, entries)
    }

    /// The whole file that the package calls `media_ref`, as its reader gets it.
    async fn file(&self, answer: &ExportAnswer, media_ref: &str) -> Result<Vec<u8>, PackageError> {
        let (reader, scope) = (module(READER), SendScope::Internal);
        let id = &answer.package_id;
        let mut bytes = Vec::new();
        let mut offset = Some(0);
        while let Some(at) = offset {
            let page = self
                .registry
                .media_page(Some(&reader), &scope, id, media_ref, at, 9_000)
                .await?;
            bytes.extend(page.bytes);
            offset = page.next_offset;
        }
        Ok(bytes)
    }

    async fn command(&self, key: &BindIdentity, command: StoreCommand) -> StoreOutcome {
        let outcome = self.registry.route_store_command(key, command).await;
        outcome.unwrap()
    }

    /// Opens the session's actor, which writes the head, with a command that changes nothing.
    async fn opened(&self, key: &BindIdentity) {
        let command = StoreCommand::ReleasePackage("0123456789abcdef.unknown".into());
        let outcome = self.command(key, command).await;
        assert!(
            matches!(outcome, StoreOutcome::PackageReleased),
            "{outcome:?}"
        );
        assert_eq!(self.registry.slot_state(key), Some("open"));
    }

    /// Exports the session `key` while its files can't be written. Its actor goes away, although
    /// it would stay open for a long time.
    async fn export_fails(&self, key: &BindIdentity) {
        let refused = self.export_as(key, Some(&owner()), &request("k")).await;
        assert_eq!(refused.unwrap_err().code(), "transient");
        assert_eq!(self.in_memory(), 0, "nobody was told this package's id");
        self.closed(key).await;
    }

    /// Waits until no actor holds the session `key`, so that a test can write it.
    async fn closed(&self, key: &BindIdentity) {
        broca_test_support::wait_until("the session's actor closes", || async {
            match self.registry.slot_state(key) {
                None => Ok(()),
                Some(state) => Err(state.to_owned()),
            }
        })
        .await;
    }

    /// Appends `record` to the closed session `key`.
    pub(super) async fn append(&self, key: &BindIdentity, record: Record) {
        self.closed(key).await;
        let backend = LocalBackend::for_state_root(CLASS.store_root(&self.root), &self.root);
        let mut session = Session::load(&backend, addr(key), &triple(key), &deployment())
            .await
            .unwrap();
        session.append(&[record], true).await.unwrap();
        session.close().await.unwrap();
    }

    fn in_memory(&self) -> usize {
        self.registry.packages().kept()
    }
}

/// Sessions whose actor closes at once, as soon as it has answered.
async fn brief(name: &str) -> Rig {
    Rig::new(name, Duration::from_millis(1)).await
}

#[tokio::test]
async fn an_export_answers_what_its_pages_hold_and_the_same_key_answers_the_same() {
    let rig = brief("export").await;
    let (one, two) = (rig.key("one"), rig.key("two"));
    let part = seed(&rig, &one).await;
    seed(&rig, &two).await;
    // Two sessions at once.
    let (first, second) = tokio::join!(rig.export(&one, "k"), rig.export(&two, "k"));
    assert_ne!(first.package_id, second.package_id);
    let ((header, entries), (other, _)) = tokio::join!(rig.package(&first), rig.package(&second));
    assert_eq!(header["package_id"], json!(first.package_id));
    assert_ne!(
        header["source"]["session_ref"],
        other["source"]["session_ref"]
    );
    assert_eq!(header["source"]["harness"], "broca");
    // The chat's compaction provider knows the session by this name.
    assert_eq!(header["source"]["session"], one.session);
    assert_eq!(
        header["source"]["model"],
        json!({"provider": "p", "model": "m"})
    );
    assert_eq!(header["through"], json!({"mid": "m4", "source_entry": 4}));
    let parts = &header["sealed"]["parts"];
    assert_eq!(parts[0]["locator"], json!(part.locator));
    assert_eq!(parts[0]["through"]["ordinal"], 3);
    assert_eq!(header["tag_floor"], 4, "a file takes no number");
    assert_eq!(header.get("compaction"), None);
    let mids: Vec<_> = entries
        .iter()
        .map(|entry| entry.source_mid.as_str())
        .collect();
    assert_eq!(mids, ["m4"]);

    // The same request again, also of a module that started again.
    rig.closed(&one).await;
    let restarted = rig.restarted().await;
    for rig in [&rig, &restarted] {
        assert_eq!(rig.export(&one, "k").await, first);
        assert_eq!(rig.package(&first).await, (header.clone(), entries.clone()));
    }
    // Another key makes another package of the same messages, and the first one stays readable.
    let again = rig.export(&one, "k2").await;
    assert_ne!(again.package_id, first.package_id);
    assert_eq!(rig.package(&again).await.1, entries);
    assert_eq!(rig.package(&first).await.1, entries);
}

/// A coordinator that repeats a key with other parameters would take the first package for the one
/// it asked for now.
#[tokio::test]
async fn a_key_that_made_an_export_is_refused_with_other_parameters() {
    let rig = brief("export-key").await;
    let (closed, short) = (rig.key("closed"), rig.key("short"));
    seed(&rig, &closed).await;
    let mut records = vec![started("r1", None)];
    records.extend((1..=2).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1"), freeze()]);
    rig.seed_in(CLASS, &short, &records, false).await;
    let mut whole = request("k");
    (whole.sealed, whole.through_mid) = (false, "m2".into());
    for (key, request) in [(&closed, request("k")), (&short, whole)] {
        let answer = rig.export_as(key, Some(&owner()), &request).await.unwrap();
        rig.closed(key).await;
        let files = rig.files();
        let changes: [fn(&mut ExportRequest); 3] = [
            |request| request.reader = "somebody-else".into(),
            |request| request.through_mid = "m1".into(),
            |request| request.sealed = !request.sealed,
        ];
        for change in changes {
            let mut other = request.clone();
            change(&mut other);
            let refused = rig.export_as(key, Some(&owner()), &other).await;
            assert_eq!(refused, Err(PackageError::KeyReused), "{other:?}");
        }
        assert_eq!(rig.files(), files);
        let again = rig.export_as(key, Some(&owner()), &request).await;
        assert_eq!(again.unwrap(), answer);
    }
}

/// The actor looks again before it records an export: the session was read, and its package made,
/// while others could still change it.
#[tokio::test]
async fn an_export_that_came_too_late_is_not_recorded() {
    let rig = Rig::new("export-late", Duration::from_secs(600)).await;
    let (chat, live, paused) = (rig.key("chat"), rig.key("live"), rig.key("paused"));
    seed(&rig, &chat).await;
    seed_chat(&rig, &live, &[]).await;
    let mut records = vec![started("r1", None)];
    records.extend(user_message(1, 0));
    records.push(store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired));
    records.push(freeze());
    rig.seed_in(CLASS, &paused, &records, false).await;
    let first = rig.export(&chat, "k").await;
    let command = |move_id: &str, request_key: &str| RecordExportCommand {
        move_id: move_id.into(),
        package_id: "0123456789abcdef.late".into(),
        receipt: HarnessPackage {
            request_key: request_key.into(),
            reader: READER.into(),
            through_mid: "m4".into(),
            after: 3,
            bytes: 1,
            sha256: "0a".repeat(32),
            entries: 1,
            media: 0,
            media_bytes: 0,
            created_at_ms: 1,
            sealed: Some(true),
        },
    };
    let record = |command| StoreCommand::RecordExport(Box::new(command));
    for (key, late, reason) in [
        (&chat, command("move-two", "k2"), "another move froze it"),
        (&live, command(MOVE, "k2"), "nothing froze it"),
        // It waits for a sign-in, so its run can still go on.
        (&paused, command(MOVE, "k2"), "a run isn't finished"),
    ] {
        rig.opened(key).await;
        let files = rig.session_files(key);
        let outcome = rig.command(key, record(late)).await;
        assert!(
            matches!(outcome, StoreOutcome::NotFrozen),
            "{reason}: {outcome:?}"
        );
        assert_eq!(rig.session_files(key), files, "{reason}");
    }
    let files = rig.session_files(&chat);
    let outcome = rig.command(&chat, record(command(MOVE, "k"))).await;
    let StoreOutcome::Exported(export) = outcome else {
        panic!("the key's own export is answered: {outcome:?}");
    };
    assert_eq!(export.package_id, first.package_id);
    assert_eq!(rig.session_files(&chat), files);

    // Nothing else stood in the way of these commands.
    let outcome = rig.command(&chat, record(command(MOVE, "k2"))).await;
    let StoreOutcome::Exported(export) = outcome else {
        panic!("an export in time is recorded: {outcome:?}");
    };
    assert_eq!(export.package_id, "0123456789abcdef.late");
    assert_ne!(rig.session_files(&chat), files);
}

/// The state root couldn't name the format of the receipt, so the log was never written. The next
/// request opens the session again and finds it as stored.
#[tokio::test]
async fn an_export_whose_format_was_not_named_is_repeated() {
    let rig = Rig::new("export-no-floor", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    rig.opened(&key).await;
    // A folder where the list of formats belongs can't be written like a file.
    let floor = rig.root.join("feature-floor");
    let aside = rig.root.join("floor-aside");
    std::fs::rename(&floor, &aside).unwrap();
    std::fs::create_dir(&floor).unwrap();
    rig.export_fails(&key).await;
    std::fs::remove_dir(&floor).unwrap();
    std::fs::rename(&aside, &floor).unwrap();
    let answer = rig.export(&key, "k").await;
    rig.package(&answer).await;
}

/// The disk filled up in the middle of the receipt, so the log ends with half of one.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_export_whose_receipt_was_cut_off_is_repeated() {
    let rig = Rig::new("export-full-disk", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    rig.opened(&key).await;
    broca_session_store::backend::fill_disk_for_next_append_for_test();
    rig.export_fails(&key).await;
    let answer = rig.export(&key, "k").await;
    rig.package(&answer).await;
}

#[tokio::test]
async fn a_file_is_served_by_pages_and_only_if_the_package_names_it() {
    let rig = brief("export-media").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    assert_eq!((answer.media.count, answer.media.bytes), (1, 20_009));
    let (_, entries) = rig.package(&answer).await;
    let Part::File(file) = &entries[0].parts[1] else {
        panic!("{entries:?}");
    };
    rig.closed(&key).await;
    let files = rig.files();
    for rig in [&rig, &rig.restarted().await] {
        let page = |media_ref: String, offset, limit| {
            let registry = &rig.registry;
            let package_id = &answer.package_id;
            async move {
                registry
                    .media_page(
                        Some(&module(READER)),
                        &SendScope::Internal,
                        package_id,
                        &media_ref,
                        offset,
                        limit,
                    )
                    .await
            }
        };
        let mut bytes = Vec::new();
        let mut offset = Some(0);
        while let Some(at) = offset {
            let page = page(file.media_ref.clone(), at, 9_000).await.unwrap();
            bytes.extend(page.bytes);
            offset = page.next_offset;
        }
        assert_eq!(bytes, picture());
        for (media_ref, offset, limit, field) in [
            (file.sha256.clone(), 0, 1, "media_ref"),
            (file.media_ref.clone(), 20_010, 1, "offset"),
            (file.media_ref.clone(), 0, 0, "limit"),
            (file.media_ref.clone(), 0, 1_048_577, "limit"),
        ] {
            let refused = page(media_ref, offset, limit).await.unwrap_err();
            assert_eq!(refused.detail(), Some(json!({"field": field})));
        }
    }
    assert_eq!(rig.files(), files, "a page writes nothing");
}

/// The package has two places for a tool result's files: beside its text, or, when the text goes
/// on after a file, among its parts. The reader gets the bytes of both.
#[tokio::test]
async fn the_files_of_tool_results_are_served_wherever_the_result_shows_them() {
    let rig = brief("export-tool-files").await;
    let key = rig.key("chat");
    let mut runs = Runs::new(&Shape::production(0), 0);
    let mut batches = runs.start("r1");
    batches.extend(runs.tool_step("r1", 1, 2));
    batches.extend(runs.finish("r1", 2));
    batches.push(vec![store_billed("r1"), freeze()]);
    let Record::RunStart(start) = &mut batches[0][0] else {
        unreachable!("a run begins with its start");
    };
    start.principal = Some(serde_json::to_value(owner()).unwrap());

    let files = [picture(), [picture(), b"another".to_vec()].concat()];
    let mut unplaced = files.iter();
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(&key), triple(&key), &deployment(), false)
        .await
        .unwrap();
    for mut batch in batches {
        let mut media = Vec::new();
        for (at, record) in batch.iter_mut().enumerate() {
            let Record::ToolReply(reply) = record else {
                continue;
            };
            let bytes = unplaced.next().unwrap();
            let file = broca_core::media_validation::validate_media(bytes, "application/pdf");
            let words = |text: &str| ToolOutputPart::Text { text: text.into() };
            let mut parts = vec![
                words("Here it is."),
                ToolOutputPart::Media {
                    media: file.unwrap(),
                },
            ];
            if unplaced.len() == 0 {
                parts.push(words("Is that the one?"));
            }
            reply.result.output = ToolOutput::Parts { parts };
            media.push(NewMedia {
                record: at,
                part: 1,
                bytes: bytes.clone(),
            });
        }
        session.append_media(&batch, media, true).await.unwrap();
    }
    session.close().await.unwrap();
    assert_eq!(unplaced.len(), 0);

    let mut whole = request("k");
    (whole.sealed, whole.through_mid) = (false, "m-syn-00000004".into());
    let answer = rig.export_as(&key, Some(&owner()), &whole).await.unwrap();
    let bytes: usize = files.iter().map(Vec::len).sum();
    assert_eq!(
        (answer.media.count, answer.media.bytes),
        (2, bytes as u64),
        "{answer:?}"
    );
    let (_, entries) = rig.package(&answer).await;
    let parts = entries.iter().flat_map(|entry| &entry.parts);
    let tools = parts.filter_map(|part| match part {
        Part::Tool(tool) => Some(tool),
        _ => None,
    });
    let tools: Vec<_> = tools.collect();
    let [beside, among] = &tools[..] else {
        panic!("{tools:?}");
    };
    let Some([Attachment::File(beside)]) = beside.attachments.as_deref() else {
        panic!("{beside:?}");
    };
    let Some([ResultPart::Text(_), ResultPart::File(among), ResultPart::Text(_)]) =
        among.output_parts.as_deref()
    else {
        panic!("{among:?}");
    };
    for (media_ref, bytes) in [&beside.media_ref, &among.media_ref]
        .into_iter()
        .zip(&files)
    {
        assert_eq!(rig.file(&answer, media_ref).await.as_ref(), Ok(bytes));
    }
}

/// A file is read whole, and one at a time in the whole module, so that readers of many files
/// can't fill the memory together. Pages of packages don't wait for that, only for a package that
/// is being made.
#[tokio::test]
async fn files_are_read_one_at_a_time_and_packages_made_one_at_a_time() {
    let rig = brief("export-turns").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    let id = &answer.package_id;
    let (_, entries) = rig.package(&answer).await;
    let Part::File(file) = &entries[0].parts[1] else {
        panic!("{entries:?}");
    };
    let packages = Arc::clone(rig.registry.packages());
    let (reader, scope) = (module(READER), SendScope::Internal);
    let medium = rig
        .registry
        .media_page(Some(&reader), &scope, id, &file.media_ref, 0, 3);
    let mut medium = std::pin::pin!(medium);
    let moment = Duration::from_millis(200);
    let reading = packages.reading.lock().await;
    assert!(tokio::time::timeout(moment, &mut medium).await.is_err());
    rig.page(id).await.unwrap();
    drop(reading);
    assert_eq!(medium.await.unwrap().bytes, b"%PD");

    packages.forget(&addr(&key).0, None);
    let making = packages.making.lock().await;
    let page = rig.page(id);
    let mut page = std::pin::pin!(page);
    assert!(tokio::time::timeout(moment, &mut page).await.is_err());
    drop(making);
    page.await.unwrap();
}

#[tokio::test]
async fn a_file_without_stored_bytes_is_named_and_its_page_is_gone() {
    let rig = brief("export-lost-file").await;
    let key = rig.key("chat");
    let mut message = user_message(1, 0);
    let Record::Input(input) = &mut message[0] else {
        unreachable!("a message starts with its input");
    };
    let reference = broca_core::media_validation::validate_media(&picture(), "application/pdf");
    Arc::make_mut(&mut input.message)
        .content
        .push(ContentBlock::Media(reference.unwrap()));
    let mut records = vec![started("r1", None)];
    records.extend(message);
    records.extend([store_end("r1", ENDED_MS), store_billed("r1"), freeze()]);
    rig.seed_in(CLASS, &key, &records, false).await;
    let mut whole = request("k");
    (whole.sealed, whole.through_mid) = (false, "m1".into());
    let answer = rig.export_as(&key, Some(&owner()), &whole).await.unwrap();
    assert_eq!(
        (answer.media.count, answer.media.bytes),
        (1, picture().len() as u64)
    );
    let (_, entries) = rig.package(&answer).await;
    let Part::File(file) = &entries[0].parts[1] else {
        panic!("{entries:?}");
    };
    let refused = rig.file(&answer, &file.media_ref).await.unwrap_err();
    assert_eq!(refused.code(), "harness_move_media_gone");
    assert_eq!(
        refused.detail(),
        Some(json!({"sha256": hex(&Sha256::digest(picture()))}))
    );
}

#[tokio::test]
async fn a_deleted_stored_file_still_answers_retryably() {
    let rig = brief("export-deleted-file").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    let (_, entries) = rig.package(&answer).await;
    let Part::File(file) = &entries[0].parts[1] else {
        panic!("{entries:?}");
    };
    rig.closed(&key).await;
    let files: Vec<_> = rig
        .session_files(&key)
        .into_keys()
        .filter(|path| path.to_string_lossy().contains("-media-"))
        .collect();
    assert_eq!(files.len(), 1, "{files:?}");
    std::fs::remove_file(rig.root.join(&files[0])).unwrap();
    let refused = rig.file(&answer, &file.media_ref).await.unwrap_err();
    assert_eq!(refused.code(), "transient");
    let refused = crate::uploads::media_read(
        &rig.registry,
        &key,
        json!({"sha256": file.sha256, "offset": 0, "length": 1}),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, ServeError::Open(message, _) if message.contains("broca could not read the attachment"))
    );
}

#[tokio::test]
async fn pages_write_nothing_and_a_package_is_made_once_for_all_of_them() {
    let rig = brief("export-reads").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    rig.closed(&key).await;
    let files = rig.files();
    let restarted = rig.restarted().await;
    rig.package(&answer).await;
    restarted.package(&answer).await;
    assert_eq!(restarted.in_memory(), 1);
    assert_eq!(rig.files(), files);
    let refused = restarted
        .page_as(&module(READER), &answer.package_id, answer.bytes + 1, 1)
        .await;
    assert_eq!(
        refused.unwrap_err().detail(),
        Some(json!({"field": "offset"}))
    );
}

/// Whoever isn't the package's reader or the session's owner learns nothing of either.
#[tokio::test]
async fn only_the_owner_exports_and_only_the_reader_and_the_owner_read() {
    let rig = brief("export-callers").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let before = rig.session_files(&key);
    let strangers = [
        None,
        Some(BindPrincipal::Direct),
        Some(module("somebody-else")),
    ];
    for stranger in strangers
        .iter()
        .map(Option::as_ref)
        .chain([Some(&module(READER))])
    {
        let refused = rig.export_as(&key, stranger, &request("k")).await;
        assert_eq!(refused, Err(PackageError::NotPermitted), "{stranger:?}");
    }
    assert_eq!(rig.session_files(&key), before);

    let answer = rig.export(&key, "k").await;
    let id = &answer.package_id;
    let scope = SendScope::Internal;
    for stranger in strangers.iter().map(Option::as_ref) {
        let registry = &rig.registry;
        let page = registry.package_page(stranger, &scope, id, 0, 1).await;
        assert_eq!(page, Err(PackageError::NotPermitted), "{stranger:?}");
        let page = registry.media_page(stranger, &scope, id, "x", 0, 1).await;
        assert_eq!(page, Err(PackageError::NotPermitted), "{stranger:?}");
        let release = registry.release_package(stranger, &scope, id).await;
        assert_eq!(release, Err(PackageError::NotPermitted), "{stranger:?}");
    }
    // Only the coordinator lets a package go.
    assert_eq!(
        rig.release_package(&module(READER), id).await,
        Err(PackageError::NotPermitted)
    );
    assert_eq!(
        rig.page_as(&owner(), id, 0, 9).await,
        rig.page_as(&module(READER), id, 0, 9).await
    );
}

#[tokio::test]
async fn selected_turn_keeps_a_frozen_chat_busy_and_refuses_harness_export() {
    let rig = brief("export-selected-turn").await;
    let key = rig.key("frozen");
    seed_chat(&rig, &key, &[selected_turn(), freeze()]).await;
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert_eq!(view.operations.queue[0].selected_turn, Some(true));
    assert_eq!(
        crate::store_open::left::unfinished(&view.operations),
        Some("send_queued")
    );

    let before = rig.files();
    assert_eq!(rig.registry.slot_state(&key), None);
    let refused = rig
        .export_as(&key, Some(&owner()), &request("k"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "harness_move_not_frozen");
    assert_eq!(rig.files(), before);
    let after = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert_eq!(after.operations.queue, view.operations.queue);
}

fn selected_turn() -> Record {
    let Record::QueuedSend(mut queued) = store_queued(None, ENDED_MS) else {
        unreachable!("store_queued constructs a queued send");
    };
    queued.send_id = Some("selected-send".into());
    queued.delivery = Some("selected_turn".into());
    queued.replaces_send_id = Some("previous-send".into());
    queued.request = Some(
        json!({
            "model": {"provider_module_id": "synthetic", "model_id": "fixture"},
            "service_tier_level": null,
        })
        .into(),
    );
    Record::QueuedSend(queued)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn selected_turn_boot_sweep_keeps_a_candidate_with_no_current_original() {
    use crate::store_open::{recovery, recovery_index};
    let rig = Rig::new("boot-selected-turn", Duration::from_secs(60)).await;
    let key = rig.key("waiting");
    seed_chat(&rig, &key, &[selected_turn()]).await;
    let mut session = Session::load(
        rig.runtime.backend(CLASS),
        addr(&key),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let pending = session.operations.queue[0].clone();
    session
        .append(
            &[Record::Retraction(
                broca_session_store::record::Retraction {
                    submission_id: pending.submission_id.clone(),
                    failure: None,
                    ended: None,
                },
            )],
            true,
        )
        .await
        .unwrap();
    session.operations.queue.push(pending);
    session.seal(None, ENDED_MS).await.unwrap();
    session.close().await.unwrap();
    let root = CLASS.store_root(&rig.root);
    recovery::register_candidate(&root, &addr(&key)).unwrap();
    recovery_index::prepare_complete_for_test(&root).unwrap();
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    let rig = rig.restarted().await;
    assert_eq!(rig.registry.slot_state(&key), None);
    let sweep = rig.registry.recover_store_crash_orphans().await.unwrap();
    assert_eq!((sweep.recovered, sweep.retired), (1, 0), "{sweep:?}");
    assert!(sweep.unfinished.is_empty(), "{sweep:?}");
    assert!(recovery_index::registered_for_test(&root, &addr(&key)));
    let repeated = rig
        .registry
        .recover_store_sessions_left(&sweep.unfinished)
        .await
        .unwrap();
    assert_eq!(repeated.inspected, 0);
    let after = rig.runtime.current_view(&key).await.unwrap().unwrap();
    let new: Vec<_> = after
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, _)| *seq >= view.next_seq())
        .collect();
    assert!(
        matches!(new.as_slice(), [(_, Record::WriterOpened(_))]),
        "{new:?}"
    );
    assert_eq!(after.operations.queue, view.operations.queue);
}

#[tokio::test]
async fn an_export_is_refused_with_its_reason_and_writes_nothing() {
    let rig = brief("export-refused").await;
    let me = owner();
    let (frozen, live, short, paused, empty) = (
        rig.key("frozen"),
        rig.key("live"),
        rig.key("short"),
        rig.key("paused"),
        rig.key("empty"),
    );
    let mut records = finished(None);
    records.push(freeze());
    rig.seed_in(CLASS, &empty, &records, false).await;
    seed_chat(&rig, &frozen, &[freeze()]).await;
    seed_chat(&rig, &live, &[]).await;
    let mut records = vec![started("r1", None)];
    records.extend(user_message(1, 0));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1"), freeze()]);
    rig.seed_in(CLASS, &short, &records, false).await;
    records.truncate(3);
    records.push(store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired));
    records.push(freeze());
    rig.seed_in(CLASS, &paused, &records, false).await;
    let part = seed_chat(&rig, &rig.key("before"), &[]).await;
    let continuing = rig.key("continuing");
    seed_continuing(&rig, &continuing, &part).await;
    rig.append(&continuing, freeze()).await;

    let before = rig.files();
    let with = |change: &dyn Fn(&mut ExportRequest)| {
        let mut request = request("k");
        change(&mut request);
        request
    };
    for (key, request, code, detail) in [
        (&live, with(&|_| ()), "harness_move_not_frozen", None),
        (
            &rig.key("nowhere"),
            with(&|_| ()),
            "harness_move_not_frozen",
            None,
        ),
        (
            &frozen,
            with(&|request| request.move_id = "move-two".into()),
            "harness_move_not_frozen",
            None,
        ),
        // Its run waits for a sign-in, so it isn't idle.
        (&paused, with(&|_| ()), "harness_move_not_frozen", None),
        (
            &frozen,
            with(&|request| request.through_mid = "m3".into()),
            "harness_move_source_advanced",
            Some(json!({"newest_mid": "m4"})),
        ),
        (
            &continuing,
            with(&|request| request.sealed = false),
            "sealed_history_required",
            None,
        ),
        // A run ended without a message, so nothing could be handed over.
        (
            &empty,
            with(&|request| request.sealed = false),
            "harness_move_unsupported",
            Some(json!({"harness": "broca"})),
        ),
        (
            &frozen,
            with(&|request| request.reader = String::new()),
            "invalid_params",
            Some(json!({"field": "reader"})),
        ),
        (
            &frozen,
            with(&|request| request.request_key = "x".repeat(257)),
            "invalid_params",
            Some(json!({"field": "request_key"})),
        ),
    ] {
        let refused = rig.export_as(key, Some(&me), &request).await.unwrap_err();
        assert_eq!(
            (refused.code(), refused.detail()),
            (code, detail),
            "{refused:?}"
        );
        assert_eq!(rig.files(), before, "{refused:?}");
    }
}

/// A short chat moves as a whole. One that continues a chat and has nothing in use hands over no
/// message, and names the last one that stays.
#[tokio::test]
async fn a_whole_chat_and_one_with_nothing_in_use_are_exported_too() {
    let rig = brief("export-ends").await;
    let (short, continuing) = (rig.key("short"), rig.key("continuing"));
    let mut records = vec![started("r1", None)];
    records.extend((1..=2).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1"), freeze()]);
    rig.seed_in(CLASS, &short, &records, false).await;
    let mut whole = request("k");
    (whole.sealed, whole.through_mid) = (false, "m2".into());
    let answer = rig.export_as(&short, Some(&owner()), &whole).await.unwrap();
    let (header, entries) = rig.package(&answer).await;
    assert_eq!((entries.len(), header.get("sealed")), (2, None));

    let part = seed_chat(&rig, &rig.key("before"), &[]).await;
    seed_continuing(&rig, &continuing, &part).await;
    rig.append(&continuing, freeze()).await;
    let mut none = request("k");
    none.through_mid = "m3".into();
    let answer = rig.export_as(&continuing, Some(&owner()), &none).await;
    let answer = answer.unwrap();
    let (header, entries) = rig.package(&answer).await;
    assert!(entries.is_empty());
    assert_eq!(header["through"], json!({"mid": "m3", "source_entry": 3}));
    assert_eq!(header["tag_floor"], json!(part.through.tag_checkpoint));
}

/// The package follows from the session, so it is gone as soon as the session may change again,
/// also for a reader whose last page came from memory.
#[tokio::test]
async fn a_thaw_ends_the_pages_and_a_new_freeze_does_not_bring_them_back() {
    let rig = brief("export-thaw").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    let id = &answer.package_id;
    rig.page(id).await.unwrap();
    let abort = AbortRequest {
        move_id: MOVE.into(),
        request_key: "abort-one".into(),
    };
    let caller = MoveCaller {
        principal: Some(owner()),
        scope: SendScope::Internal,
    };
    let abort = MoveRequest::Abort(abort);
    let aborted = rig.registry.route_harness_move(&key, caller, abort).await;
    assert_eq!(aborted, Ok(MoveAnswer::Aborted));
    assert_eq!(rig.in_memory(), 0);
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    rig.append(&key, freeze()).await;
    for rig in [&rig, &rig.restarted().await] {
        assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    }
    assert_eq!(rig.release_package(&owner(), id).await, Ok(()));
    let again = rig.export(&key, "k").await;
    assert_ne!(again.package_id, *id);

    // Whatever writes the session, a page from memory is checked against it.
    rig.page(&again.package_id).await.unwrap();
    let thawed = HarnessThawed {
        move_id: MOVE.into(),
        request_key: "abort-two".into(),
    };
    rig.append(&key, Record::HarnessThawed(thawed)).await;
    assert_eq!(rig.in_memory(), 1);
    assert_eq!(rig.page(&again.package_id).await, Err(PackageError::Gone));
    assert_eq!(rig.in_memory(), 0);
}

#[tokio::test]
async fn a_released_package_is_gone_for_good_and_its_request_still_answers() {
    let rig = brief("export-release").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let (answer, kept) = (rig.export(&key, "k").await, rig.export(&key, "k2").await);
    let id = &answer.package_id;
    rig.package(&answer).await;
    assert_eq!(rig.in_memory(), 1);
    rig.release_package(&owner(), id).await.unwrap();
    assert_eq!(rig.in_memory(), 0);
    rig.closed(&key).await;
    let files = rig.files();
    rig.release_package(&owner(), id).await.unwrap();
    rig.release_package(&owner(), "0123456789abcdef.unknown")
        .await
        .unwrap();
    rig.release_package(&owner(), "not an id").await.unwrap();
    assert_eq!(rig.files(), files);
    for rig in [&rig, &rig.restarted().await] {
        assert_eq!(rig.page(id).await, Err(PackageError::Gone));
        assert_eq!(rig.export(&key, "k").await, answer);
        rig.package(&kept).await;
    }
}

#[tokio::test]
async fn a_left_session_serves_no_package() {
    let rig = brief("export-left").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    let id = &answer.package_id;
    rig.page(id).await.unwrap();
    rig.leave(&key).await.unwrap();
    assert_eq!(rig.in_memory(), 0);
    let files = rig.files();
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    let refused = rig.export_as(&key, Some(&owner()), &request("k")).await;
    assert_eq!(refused, Err(PackageError::SessionLeft));
    // Somebody else hears what they heard before the session was left.
    let stranger = module("somebody-else");
    let refused = rig.export_as(&key, Some(&stranger), &request("k")).await;
    assert_eq!(refused, Err(PackageError::NotPermitted));
    let refused = rig.page_as(&stranger, id, 0, 9).await;
    assert_eq!(refused, Err(PackageError::NotPermitted));
    assert_eq!(rig.release_package(&owner(), id).await, Ok(()));
    assert_eq!(rig.files(), files);
}

/// The receipt says what was answered. A build that would write other bytes serves none.
#[tokio::test]
async fn a_package_that_another_build_would_make_otherwise_is_gone() {
    let rig = brief("export-build").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let answer = rig.export(&key, "k").await;
    rig.closed(&key).await;
    let mut other = Rig::at(
        rig.root.clone(),
        Duration::from_millis(1),
        Arc::new(Renamed),
    )
    .await;
    other.borrowed_root = true;
    assert_eq!(
        other.page(&answer.package_id).await,
        Err(PackageError::Gone)
    );
    // The move goes on with another key.
    let again = other.export(&key, "k2").await;
    let (header, _) = other.package(&again).await;
    assert_eq!(header["source"]["runner_module"], "renamed");
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_package_is_served_for_a_day() {
    let rig = brief("export-day").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let at = |now: u64| {
        let control = json!({ "now_ms": now }).to_string();
        std::fs::write(rig.root.join("test-clock"), control).unwrap();
        rig.service.clock.refresh().unwrap();
    };
    const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
    at(ENDED_MS);
    let answer = rig.export(&key, "k").await;
    let id = &answer.package_id;
    rig.closed(&key).await;
    let packages = rig.registry.packages();
    let kept = || packages.get(&addr(&key).0, id);
    at(ENDED_MS + DAY_MS - 1);
    rig.page(id).await.unwrap();
    // The next page needs no look at the session, so this package's age is all that ends it.
    assert!(kept().unwrap().seen_at.is_some());
    at(ENDED_MS + DAY_MS);
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    assert!(kept().is_none());
    // Now it would have to be made again, which the unchanged session still allows.
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    at(ENDED_MS + DAY_MS - 1);
    rig.page(id).await.unwrap();
    at(ENDED_MS + DAY_MS);
    packages.forget(&addr(&key).0, None);
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    assert!(kept().is_none());
    assert_eq!(rig.export(&key, "k").await, answer);
    assert_eq!(rig.page(id).await, Err(PackageError::Gone));
    let again = rig.export(&key, "k2").await;
    rig.package(&again).await;
}

/// Copies everything below `from` to `to`.
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// The module ends at any write of an export and starts again. The chat is still frozen and
/// whole, and the same request gives a package that is read to its end.
#[tokio::test]
async fn an_export_stopped_at_any_write_is_repeated_with_the_same_key() {
    let rig = brief("export-kill").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let before = rig.root.with_extension("before");
    let _ = std::fs::remove_dir_all(&before);
    copy(&rig.root, &before);
    let old = files_below(&rig.root);
    rig.export(&key, "k").await;
    rig.closed(&key).await;
    // A lock holds nothing, and the test clock's report isn't written by a released build.
    let changed: Vec<_> = files_below(&rig.root)
        .into_iter()
        .filter(|(path, digest)| old.get(path) != Some(digest))
        .map(|(path, _)| path)
        .filter(|path| !path.ends_with("feature-floor.lock"))
        .filter(|path| !path.to_string_lossy().starts_with("test-clock"))
        .collect();
    let store = CLASS.store_root(Path::new(""));
    let (heads, others): (Vec<_>, Vec<_>) = changed
        .into_iter()
        .partition(|path| path.starts_with(store.join("heads")));
    let [floor, format, log] = &others[..] else {
        panic!("an export writes {others:?}");
    };
    assert!(floor.ends_with("feature-floor") && format.ends_with("format-floor.json"));
    assert!(log.starts_with(store.join("logs")));
    let (head, mut versions): (Vec<_>, Vec<_>) =
        heads.into_iter().partition(|path| path.ends_with("head"));
    let number = |path: &PathBuf| -> u64 {
        let name = path.file_name().unwrap().to_str().unwrap();
        name.parse().unwrap()
    };
    versions.sort_by_key(number);
    // The format's number and its name are written first. Each head is written under its version
    // and then in the place of the one before, and at last the log grows.
    let mut steps = vec![(format, format), (floor, floor)];
    for version in &versions {
        steps.extend([(version, version), (version, &head[0])]);
    }
    let len = |root: &Path| std::fs::metadata(root.join(log)).unwrap().len();
    let (from, to) = (len(&before), len(&rig.root));
    assert!(from < to && !versions.is_empty());
    let whole = std::fs::read(rig.root.join(log)).unwrap();
    let states = (0..=steps.len()).map(|done| (done, from));
    let grown = (from + 1..to).step_by(5);
    let grown = grown.map(|len| (steps.len(), len));
    for (done, len) in states.chain(grown) {
        let name = format!(
            "retention-store-export-kill-{done}-{len}-{}",
            std::process::id()
        );
        let root = broca_test_support::scratch_root().join(name);
        let _ = std::fs::remove_dir_all(&root);
        copy(&before, &root);
        for (source, target) in &steps[..done] {
            std::fs::copy(rig.root.join(source), root.join(target)).unwrap();
        }
        std::fs::write(root.join(log), &whole[..len as usize]).unwrap();
        // The project's folder is part of the session's identity, so the key stays.
        let cut = Rig::at(root, Duration::from_millis(1), Arc::new(NoRuns)).await;
        exported_again(&cut, &key).await;
    }
    std::fs::remove_dir_all(&before).unwrap();
}

async fn exported_again(rig: &Rig, key: &BindIdentity) {
    let answer = rig.export(key, "k").await;
    let (_, entries) = rig.package(&answer).await;
    assert_eq!(entries[0].source_mid, "m4");
    rig.closed(key).await;
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    assert!(view.operations.harness_freeze.is_some());
    assert_eq!(view.conversation.placed, 4);
}

/// The operations as they are asked for.
#[tokio::test]
async fn the_wire_forms_are_the_contracts() {
    let rig = brief("export-wire").await;
    let key = rig.key("chat");
    seed(&rig, &key).await;
    let ask = async |method: &str, principal: &BindPrincipal, params: serde_json::Value| {
        let scope = SendScope::Internal;
        let (registry, asker) = (&rig.registry, Some(principal));
        crate::sealed_history::answer(registry, &key, asker, &scope, None, method, &params)
            .await
            .unwrap()
    };
    let exported = json!({"move_id": MOVE, "through_mid": "m4", "reader": READER,
        "request_key": "k", "sealed": true});
    // The destination compares the parts that the freeze names with the package's.
    let to = json!({"harness": "opencode", "model": {"provider": "p", "model": "m"}});
    let frozen = json!({"move_id": MOVE, "request_key": "again", "sealed": {"to": to}});
    let frozen = ask("harness_move.freeze", &owner(), frozen).await.unwrap();
    assert_eq!(frozen["through"], json!({"mid": "m4", "source_entry": 4}));
    let exported = ask("harness_move.export", &owner(), exported)
        .await
        .unwrap();
    let answer = serde_json::from_value(exported.clone()).unwrap();
    let (header, _) = rig.package(&answer).await;
    assert!(frozen["sealed"]["parts"].is_array(), "{frozen}");
    assert_eq!(header["sealed"]["parts"], frozen["sealed"]["parts"]);
    assert_eq!(exported["format"], "harness-move/v1");
    assert_eq!(exported["media"], json!({"count": 1, "bytes": 20_009}));
    let id = &exported["package_id"];
    let bytes = exported["bytes"].as_u64().unwrap();
    let reader = module(READER);
    let page = json!({"package_id": id, "offset": bytes - 2, "limit": 5});
    let page = ask("harness_move.package_page", &reader, page)
        .await
        .unwrap();
    assert_eq!(
        page,
        json!({"package_id": id, "offset": bytes - 2, "data_base64": "fQo=",
            "sha256": hex(&Sha256::digest(b"}\n")), "next_offset": null})
    );
    let media_ref = format!("{}:application/pdf", hex(&Sha256::digest(picture())));
    let page = json!({"package_id": id, "media_ref": media_ref, "offset": 0, "limit": 3});
    let page = ask("harness_move.media_page", &reader, page).await.unwrap();
    assert_eq!(
        page,
        json!({"package_id": id, "media_ref": media_ref, "offset": 0, "data_base64": "JVBE",
            "sha256": hex(&Sha256::digest(b"%PD")), "next_offset": 3})
    );
    for (method, params, field) in [
        (
            "harness_move.export",
            json!({"move_id": MOVE}),
            "through_mid",
        ),
        (
            "harness_move.package_page",
            json!({"package_id": id, "offset": 0, "limit": 1, "more": 1}),
            "more",
        ),
        (
            "harness_move.media_page",
            json!({"package_id": id}),
            "media_ref",
        ),
        ("harness_move.release_package", json!({}), "package_id"),
    ] {
        let refused = ask(method, &owner(), params).await.unwrap_err();
        assert_eq!(refused.code(), "invalid_params");
        assert_eq!(refused.detail(), Some(json!({"field": field})), "{method}");
    }
    let released = json!({"package_id": id});
    let released = ask("harness_move.release_package", &owner(), released).await;
    assert_eq!(released.unwrap(), json!({}));
    let page = json!({"package_id": id, "offset": 0, "limit": 5});
    let refused = ask("harness_move.package_page", &reader, page).await;
    assert_eq!(refused.unwrap_err().code(), "harness_move_package_gone");
}
