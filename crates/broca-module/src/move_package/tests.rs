//! What a package holds is what the exporter makes of the session, whatever is in it: the
//! scenarios of other test modules call [`check`] through the exporter's own comparison.

use std::sync::Arc;
use std::time::Duration;

use broca_neutral::NeutralMessage;
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::HarnessPackage;
use broca_session_store::session::Carry;
use broca_session_store::synthetic::{write_long, Long, Shape};
use serde::Serialize;
use serde_json::Value;

use super::kept::Held;
use super::*;
use crate::store_export::tests::unread;

/// `sealed` empty orders the whole chat.
fn order(sealed: Vec<SealedPart>) -> Order {
    Order {
        package_id: "0123456789abcdef.1".into(),
        runner_module: "this-runner".into(),
        sealed: (!sealed.is_empty()).then_some(sealed),
        created_at_ms: 7,
    }
}

/// Reads a package as its reader does: by pages of any size, joined, then line by line. Returns
/// the header as it was sent and the entries.
pub(crate) fn read(package: &Package, limit: u64) -> (Value, Vec<Entry>) {
    let mut bytes = Vec::new();
    let mut offset = Some(0);
    while let Some(at) = offset {
        let (page, next) = package.page(at, limit).unwrap();
        assert!(page.len() as u64 <= limit && at == bytes.len() as u64);
        bytes.extend(page);
        offset = next;
    }
    assert_eq!(bytes.len() as u64, package.length());
    decoded(&bytes)
}

/// The header and the entries of a whole package, read with the contract's reader.
pub(crate) fn decoded(bytes: &[u8]) -> (Value, Vec<Entry>) {
    let end = bytes.iter().position(|byte| *byte == b'\n').unwrap() + 1;
    let header = serde_json::from_slice(&bytes[..end]).unwrap();
    let mut decoder = Decoder::new(bytes).unwrap();
    let mut entries = Vec::new();
    while let Some(entry) = decoder.next_entry().unwrap() {
        entries.push(entry.entry);
    }
    decoder.finish().unwrap();
    (header, entries)
}

/// Compares the package of `session` with `exported`, all of its messages.
pub(crate) async fn check<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    exported: &[NeutralMessage],
) {
    let room = |_| ();
    let whole = build(session, parts, &order(Vec::new()), &room).await;
    let whole = whole.unwrap();
    whole.check().unwrap();
    let (header, entries) = read(&whole, 1_000);
    assert_eq!(
        entries,
        to_package(&as_exported(exported.to_vec())).unwrap()
    );
    assert_eq!(
        header["through"]["mid"],
        json(&exported.last().unwrap().entry.mid)
    );
    for sealed_only in ["sealed", "tag_floor", "compaction"] {
        assert_eq!(header.get(sealed_only), None);
    }

    let again = build(session, parts, &order(Vec::new()), &room).await;
    assert_eq!(again.unwrap().sha256, whole.sha256);

    // Read a turn at a time, the messages are the same.
    let newest = Served::of(session).newest;
    let media = unread();
    let mut export = Export::new(session, parts, 0, newest, &media).unwrap();
    let mut turns = Vec::new();
    while let Some(turn) = export.next(1).await.unwrap() {
        turns.extend(turn);
    }
    assert_eq!(turns, exported);

    // Without the messages that stay behind.
    if session.first_ordinal() > 1 && session.earlier().is_empty() {
        // Nothing says where the older messages are, so the list of parts would have a gap.
        return;
    }
    let sealed = sealed_parts(session).await.unwrap_or_default();
    let Some(border) = sealed.last().map(|part| part.through.clone()) else {
        return;
    };
    let rest = build(session, parts, &order(sealed.clone()), &room).await;
    let rest = rest.unwrap();
    rest.check().unwrap();
    let (header, entries) = read(&rest, 777);
    assert_eq!(header["sealed"]["parts"], json(&sealed));
    assert!(header["tag_floor"].as_u64().unwrap() >= border.tag_checkpoint);
    let provider = crate::store_entries::frozen_provider(parts, session).unwrap();
    assert_eq!(
        header
            .get("compaction")
            .map(|compaction| &compaction["provider"]),
        provider.map(Value::String).as_ref(),
    );
    let applied = session.operations.view_applied.as_ref();
    let view = header.get("compaction").and_then(|it| it.get("view"));
    assert_eq!(
        view.map(|view| (&view["version"], &view["checksum"])),
        applied
            .map(|applied| (json(&applied.view.version), json(&applied.view.checksum)))
            .as_ref()
            .map(|(version, checksum)| (version, checksum))
            .filter(|_| header.get("compaction").is_some()),
    );
    let highest = exported.iter().filter_map(|message| message.tag_base).max();
    assert!(header["tag_floor"].as_u64().unwrap() >= highest.unwrap_or(0));
    let after = exported
        .iter()
        .position(|message| message.entry.ordinal > border.ordinal);
    let expected = &exported[after.unwrap_or(exported.len())..];
    assert_eq!(
        entries,
        to_package(&as_exported(expected.to_vec())).unwrap()
    );
    if expected.is_empty() {
        assert_eq!(header["through"]["mid"], json(&border.mid));
    }
}

fn json(value: &impl Serialize) -> Value {
    serde_json::to_value(value).unwrap()
}

fn key() -> (SessionAddr, SessionTriple, DeploymentKey) {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "package".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    (addr, triple, deployment)
}

/// A chat of about `long.messages` messages, sealed but for the last `in_use`.
async fn chat(long: &Long, in_use: u64) -> &'static MemoryBackend {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (addr, triple, deployment) = key();
    let mut session = Session::create(backend, addr, triple, &deployment, false)
        .await
        .unwrap();
    write_long(&mut session, long, |_| {}).await.unwrap();
    if in_use > 0 {
        let from = session.conversation.placed + 1 - in_use;
        session
            .seal_at_entry(from, &Carry::default(), 1)
            .await
            .unwrap();
    }
    session.close().await.unwrap();
    backend
}

/// What it costs to make the package of the last 100 messages of a chat of `messages`.
#[derive(Debug, Clone, Copy)]
struct Cost {
    messages: u64,
    /// Reads of stored messages and records.
    stored: usize,
    /// Reads of the trees that say where those are.
    trees: usize,
    peak: isize,
}

async fn cost(messages: usize) -> Cost {
    let long = Long {
        run_messages: 8,
        window: 200,
        ..Long::new(messages)
    };
    let backend = chat(&long, 100).await;
    let (addr, triple, deployment) = key();
    let view = Session::view(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    let parts = MemoryParts::default();
    let started = std::time::Instant::now();
    let allocated = broca_test_support::alloc::Counting::start();
    backend.trace_object_reads();
    let sealed = sealed_parts(&view).await.unwrap();
    let package = build(&view, &parts, &order(sealed), &|_| ()).await.unwrap();
    let reads = backend.take_object_read_trace();
    let peak = allocated.read().peak;
    let took = started.elapsed();
    drop(allocated);
    let is_stored = |name: &str| name.ends_with("/l") || name.ends_with("/t");
    let stored = reads.iter().filter(|read| is_stored(&read.name)).count();
    let cost = Cost {
        messages: package.count,
        stored,
        trees: reads.len() - stored,
        peak,
    };
    println!(
        "of {messages} messages, {} bytes in {took:?}: {cost:?}",
        package.length()
    );
    cost
}

/// The messages before the ones in use cost an export next to nothing: no more messages or records
/// are read, and the trees that lead to them grow by a few steps, as for every other read.
fn costs_no_more(short: Cost, long: Cost) {
    assert_eq!((short.messages, short.stored), (long.messages, long.stored));
    assert!(long.trees <= 8 * short.trees, "{short:?} and {long:?}");
    assert!(long.peak <= 4 * 1024 * 1024, "{long:?}");
}

#[tokio::test]
async fn an_export_costs_the_same_after_200_and_after_20_000_messages() {
    costs_no_more(cost(200).await, cost(20_000).await);
}

#[tokio::test]
#[ignore = "writes a chat of 200,000 messages, which takes a minute and a half"]
async fn an_export_costs_the_same_after_200_and_after_200_000_messages() {
    costs_no_more(cost(200).await, cost(200_000).await);
}

/// A chat above the limit is refused while it is read, before the rest of it is.
#[tokio::test]
async fn a_package_above_the_limit_is_refused_before_it_is_whole() {
    let long = Long {
        run_messages: 8,
        window: 1_000,
        shape: Shape {
            tool_result_bytes: 2 * 1024 * 1024,
            ..Shape::production(0)
        },
        ..Long::new(120)
    };
    let backend = chat(&long, 0).await;
    let (addr, triple, deployment) = key();
    let view = Session::view(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    let parts = MemoryParts::default();
    let most = std::sync::atomic::AtomicUsize::new(0);
    let room = |bytes| {
        most.fetch_max(bytes, std::sync::atomic::Ordering::Relaxed);
    };
    let refused = build(&view, &parts, &order(Vec::new()), &room).await;
    assert!(matches!(refused, Err(BuildError::TooLarge)), "{refused:?}");
    let most = most.into_inner();
    assert!((1..=MAX_BYTES).contains(&most), "{most}");
}

/// The first line is written last, so it can take a package over the limit that its messages
/// still met.
#[test]
fn the_first_line_counts_towards_the_limit() {
    let mut package = held("a.1", MAX_BYTES - 1).package;
    let package = Arc::get_mut(&mut package).unwrap();
    let model = Model::new(String::new(), String::new());
    let source = Source::new("this-runner".into(), HARNESS.into(), "chat".into(), model);
    let refused = package.finish(source, 1, &order(Vec::new()), None);
    assert!(matches!(refused, Err(BuildError::TooLarge)), "{refused:?}");
}

/// Without a message and without sealed parts there is nothing that the package could go through.
/// The registry finds no newest message in such a chat and asks for no package, so only a direct
/// caller meets this.
#[tokio::test]
async fn an_empty_chat_makes_no_package() {
    let (addr, triple, deployment) = key();
    let session = Session::create(MemoryBackend::default(), addr, triple, &deployment, false)
        .await
        .unwrap();
    let parts = MemoryParts::default();
    let refused = build(&session, &parts, &order(Vec::new()), &|_| ()).await;
    assert!(matches!(refused, Err(BuildError::Empty)), "{refused:?}");
}

fn held(package_id: &str, bytes: usize) -> Held {
    let package = Package {
        header: Vec::new(),
        entries: vec![0; bytes],
        sha256: String::new(),
        count: 0,
        through_mid: String::new(),
        media: HashMap::new(),
        media_bytes: 0,
    };
    Held {
        package_id: package_id.into(),
        receipt: HarnessPackage {
            request_key: "k".into(),
            reader: "r".into(),
            through_mid: "m".into(),
            after: 0,
            bytes: 0,
            sha256: String::new(),
            entries: 0,
            media: 0,
            media_bytes: 0,
            created_at_ms: 0,
            sealed: None,
        },
        package: Arc::new(package),
        made_from: MadeFrom::default(),
        seen_at: None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_package_is_dropped_five_minutes_after_its_last_page() {
    let packages = Arc::new(Packages::default());
    packages.keep("a", held("a.1", 1));
    tokio::time::sleep(Duration::from_secs(4 * 60)).await;
    assert!(packages.get("a", "a.1").is_some());
    tokio::time::sleep(Duration::from_secs(4 * 60)).await;
    assert_eq!(packages.kept(), 1);
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(packages.kept(), 0);
}

#[tokio::test(start_paused = true)]
async fn one_package_for_each_session_and_64_mib_for_all_stay_in_memory() {
    const MIB: usize = 1024 * 1024;
    let packages = Arc::new(Packages::default());
    packages.keep("a", held("a.1", 20 * MIB));
    packages.keep("a", held("a.2", 20 * MIB));
    assert!(packages.get("a", "a.1").is_none());
    tokio::time::sleep(Duration::from_secs(1)).await;
    packages.keep("b", held("b.1", 20 * MIB));
    tokio::time::sleep(Duration::from_secs(1)).await;
    packages.keep("c", held("c.1", 20 * MIB));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(packages.get("a", "a.2").is_some());
    // What is being made counts too, and the package used longest ago goes first.
    packages.make_room(20 * MIB);
    assert!(packages.get("b", "b.1").is_none());
    assert!(packages.get("a", "a.2").is_some() && packages.get("c", "c.1").is_some());
    packages.make_room(MAX_BYTES);
    assert_eq!(packages.kept(), 0);
}

#[test]
fn a_page_ends_within_a_line_and_the_last_one_at_the_end() {
    let mut package = held("a.1", 10).package;
    let package = Arc::get_mut(&mut package).unwrap();
    package.header = vec![1; 4];
    package.entries = vec![2; 6];
    assert_eq!(package.page(0, 3), Some((vec![1; 3], Some(3))));
    assert_eq!(package.page(3, 3), Some((vec![1, 2, 2], Some(6))));
    assert_eq!(package.page(6, 4), Some((vec![2; 4], None)));
    assert_eq!(package.page(10, 1), Some((Vec::new(), None)));
    assert_eq!(package.page(11, 1), None);
    assert_eq!(
        cut(u64::MAX, 0, u64::MAX),
        Some((0, PAGE_MAX as usize, Some(PAGE_MAX)))
    );
}
