//! What reading the whole model list costs in memory, through the poller's own path: pages in,
//! index built, copy saved. The replies are read from disk one at a time, so a test holds no more of the list than the poller does.

use super::*;
use broca_catalog::test_model_list::{model_list, pages, PAGE_BYTES, REAL_ROWS};
use broca_test_support::alloc::{Counting, Counts, Group};
use std::path::{Path, PathBuf};
// Real time, not the runtime's clock.
use std::time::Instant;

const MIB: f64 = 1024.0 * 1024.0;

/// Answers each page request with the next file, and the ChatGPT plane with "no coverage".
#[derive(Default)]
struct PagedRoute {
    pages: Mutex<VecDeque<PathBuf>>,
}

impl PagedRoute {
    /// Serve `list` next, in pages of at most `page_bytes`, written under `dir`.
    fn serve(&self, dir: &Path, list: &serde_json::Value, page_bytes: usize) {
        let mut queue = self.pages.lock().unwrap();
        for (number, page) in pages(list, page_bytes).into_iter().enumerate() {
            let path = dir.join(format!("{}-{number}.json", list["catalog_version"]));
            std::fs::write(&path, serde_json::to_vec(&page).unwrap()).unwrap();
            queue.push_back(path);
        }
    }
}

impl CatalogRoute for PagedRoute {
    fn open<'a>(
        &'a self,
        _module_id: &'a str,
        _identity: &'a BindIdentity,
    ) -> Pin<Box<dyn Future<Output = Result<PollRouteHandle, ConnError>> + Send + 'a>> {
        Box::pin(async { Ok(PollRouteHandle::Fake) })
    }

    fn call<'a>(
        &'a self,
        _route: &'a PollRouteHandle,
        _name: &'a str,
        arguments: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, ConnError>> + Send + 'a>> {
        Box::pin(async move {
            // Each reply takes its own turn of the worker, as one from the connection does.
            tokio::task::yield_now().await;
            if arguments.get("auth_method").is_some() {
                return Ok(serde_json::to_vec(&wrapped_refusal("no_coverage")).unwrap());
            }
            let path = self.pages.lock().unwrap().pop_front().expect("a page");
            Ok(std::fs::read(path).unwrap())
        })
    }
}

/// Puts the poller's own thread in `group`, so that what it allocates counts too.
fn count_list_thread(poller: &CatalogPoller, group: &'static Group) {
    let thread = poller.list_thread.get_or_init(ListThread::start);
    let (_caller, job) = list_thread::job(move || group.join());
    thread.run(job);
}

/// A runtime whose every thread counts in `group`.
fn counted_runtime(group: &'static Group) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap()
}

/// Runs `future`, noting the longest time one of its steps held the thread.
async fn longest_step<F: Future>(future: F) -> (F::Output, Duration) {
    let mut future = std::pin::pin!(future);
    let mut longest = Duration::ZERO;
    let output = std::future::poll_fn(|context| {
        let began = Instant::now();
        let step = future.as_mut().poll(context);
        longest = longest.max(began.elapsed());
        step
    })
    .await;
    (output, longest)
}

fn resident() -> f64 {
    broca_memory_relief::process_memory()
        .map_or(f64::NAN, |memory| memory.footprint_bytes as f64 / MIB)
}

/// Runs `stage` and prints one table row: the live heap and resident memory before it, at its
/// peak and after it, and what giving free pages back then costs and leaves.
fn report<T>(all: &Counting, name: &str, stage: impl FnOnce() -> (T, Duration)) -> T {
    let live_before = all.read().held as f64 / MIB;
    let resident_before = resident();
    // Linux: the resident peak restarts here, so it is this stage's own.
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    let counting = all.group().start();
    let began = Instant::now();
    let (out, step) = stage();
    let elapsed = began.elapsed();
    let Counts { held, peak, .. } = counting.read();
    drop(counting);
    let resident_peak = broca_memory_relief::process_memory()
        .map_or(f64::NAN, |memory| memory.peak_bytes as f64 / MIB);
    let resident_after = resident();
    let began = Instant::now();
    broca_memory_relief::release_freed_memory();
    let release = began.elapsed();
    println!(
        "| {name} | {live_before:.1} | {:.1} | {:.1} | {resident_before:.1} | {resident_peak:.1} | {resident_after:.1} | {:.1} | {release:.1?} | {} ms | {step:.1?} |",
        live_before + peak as f64 / MIB,
        live_before + held as f64 / MIB,
        resident(),
        elapsed.as_millis(),
    );
    out
}

/// A list small enough for a debug build, in pages that are as large a part of it as the real
/// ones are of the real list.
const ROWS: usize = 4_000;
const ROWS_PAGE_BYTES: usize = PAGE_BYTES * ROWS / REAL_ROWS;

/// A refresh may hold the list as text beside the index and one page as a tree, never the whole
/// list as a tree. The limits are multiples of the finished index: today's peaks are 1.9 (into an
/// empty module, and from the saved copy) and 3 (the old index is still served while the new one
/// is built), and with every row's tree kept they were 6 to 9.
#[test]
fn reading_the_list_never_holds_it_as_a_tree() {
    assert!(broca_test_support::alloc::installed());
    let dir = test_dir();
    let saved = dir.join("fusiform-lkg.json");
    let route = Arc::new(PagedRoute::default());
    route.serve(&dir, &model_list(ROWS, 0), ROWS_PAGE_BYTES);
    route.serve(&dir, &model_list(ROWS, 1), ROWS_PAGE_BYTES);
    assert!(route.pages.lock().unwrap().len() > 10);

    let all = Counting::start();
    let runtime = counted_runtime(all.group());
    let cache = Arc::new(CatalogCache::open(&saved));
    let poller = CatalogPoller::with_route(route, identity(), cache.clone());
    count_list_thread(&poller, all.group());
    let stage = |work: &mut dyn FnMut()| {
        let before = all.read().held;
        let counting = all.group().start();
        work();
        let Counts { held, peak, .. } = counting.read();
        ((before + held) as u64, (before + peak) as u64)
    };
    let (index, first) = stage(&mut || runtime.block_on(poller.poll_background()).unwrap());
    let (_, changed) = stage(&mut || runtime.block_on(poller.poll_background()).unwrap());
    drop((poller, cache, runtime));
    // Below zero when more was freed that was made before the count began than is still held.
    let left = all.read().held;
    let mut reopened = None;
    let (_, start) = stage(&mut || reopened = Some(CatalogCache::open(&saved)));
    assert!(reopened.unwrap().snapshot().is_ok());

    broca_test_support::alloc::Budget::new("reading the model list", "index", index as usize)
        .holder("first poll", first, 3 * index)
        .holder("poll of a changed list", changed, 4 * index)
        .holder(
            "start from the saved copy",
            (start as i64 - left as i64) as u64,
            3 * index,
        )
        .check();
}

/// The index built from pages, whose rows are kept as text, serves exactly what one built from
/// the whole parsed response does, and the saved copy has the bytes of that response.
#[tokio::test]
async fn a_list_read_in_pages_serves_and_saves_what_the_whole_response_does() {
    let list = model_list(ROWS, 0);
    let dir = test_dir();
    let saved = dir.join("fusiform-lkg.json");
    let route = Arc::new(PagedRoute::default());
    route.serve(&dir, &list, ROWS_PAGE_BYTES);
    let paged = Arc::new(CatalogCache::open(&saved));
    CatalogPoller::with_route(route, identity(), paged.clone())
        .poll_background()
        .await
        .unwrap();

    let whole: FusiformCatalogResponse = serde_json::from_value(list).unwrap();
    let reference = CatalogCache::empty();
    reference
        .install_for_test(whole.clone(), CatalogSource::Fusiform)
        .unwrap();
    let excluded = reference.health(0).unwrap().rows_excluded;
    assert!(excluded > 0, "the list has a row that can't be used");
    assert_same_catalog(&paged, &reference);

    assert!(
        std::fs::read(&saved).unwrap() == serde_json::to_vec(&whole).unwrap(),
        "the saved copy is the whole response's own JSON"
    );
    reference
        .install_for_test(whole, CatalogSource::LastKnownGood)
        .unwrap();
    assert_same_catalog(&CatalogCache::open(&saved), &reference);
}

/// Compares every field of two installed catalogs as text, which a field added later joins by
/// itself.
fn assert_same_catalog(read: &CatalogCache, reference: &CatalogCache) {
    let [read, reference] =
        [read, reference].map(|cache| cache.snapshot().unwrap().contents_for_test());
    for (line, (read, reference)) in read.lines().zip(reference.lines()).enumerate() {
        assert_eq!(read, reference, "line {line}");
    }
    assert_eq!(read.len(), reference.len());
}

/// A list the whole response's reading refuses is refused from pages too, for the same reason.
#[tokio::test]
async fn a_bad_list_is_refused_from_pages_as_from_the_whole_response() {
    let rows = 200;
    let list = model_list(rows, 0);
    let model = list["models"].as_object().unwrap().keys().next().unwrap();
    let change = |change: &dyn Fn(&mut serde_json::Value)| {
        let mut list = list.clone();
        change(&mut list);
        list
    };
    for (name, bad) in [
        (
            "withheld",
            change(&|list| list["withheld"] = serde_json::json!([{"model": model}])),
        ),
        (
            "uncertain",
            change(&|list| list["uncertain"] = serde_json::json!([{"model": model}])),
        ),
        (
            "an unknown existence",
            change(&|list| list["models"][model]["existence"] = serde_json::json!("paused")),
        ),
        (
            "no existence",
            change(&|list| list["models"][model] = serde_json::json!({})),
        ),
    ] {
        let dir = test_dir();
        let route = Arc::new(PagedRoute::default());
        // One page holds the qualification rows, which a page repeats otherwise.
        route.serve(&dir, &bad, usize::MAX);
        let cache = Arc::new(CatalogCache::open(dir.join("fusiform-lkg.json")));
        let refused = CatalogPoller::with_route(route, identity(), cache.clone())
            .poll_background()
            .await
            .unwrap_err();
        assert!(cache.snapshot().is_err(), "{name}");
        assert!(!dir.join("fusiform-lkg.json").exists(), "{name}");
        let whole = serde_json::from_value(bad).unwrap();
        let reference = CatalogCache::empty()
            .install_for_test(whole, CatalogSource::Fusiform)
            .unwrap_err();
        assert_eq!(refused, PollError::Cache(reference.to_string()), "{name}");
    }
}

/// Every poll that read a page gives its memory back, even one whose list is refused; a poll
/// that never got a page has nothing to give.
#[tokio::test]
async fn a_poll_that_read_a_page_gives_its_memory_back() {
    let given = || crate::memory_relief::GIVEN_BACK.with(std::cell::Cell::get);
    let mut stale = full_response(6, 20);
    stale.models.clear();
    let route = scripted_route(vec![
        Ok(serde_json::to_value(full_response(7, 10)).unwrap()),
        Ok(wrapped_refusal("no_coverage")),
        Ok(serde_json::to_value(stale).unwrap()),
        Ok(wrapped_refusal("no_coverage")),
        Ok(wrapped_refusal("unavailable")),
    ]);
    let poller = CatalogPoller::with_route(route, identity(), Arc::new(CatalogCache::empty()));
    poller.poll().await.unwrap();
    assert_eq!(given(), 1);
    assert!(matches!(poller.poll().await, Err(PollError::Cache(_))));
    assert_eq!(given(), 2);
    assert!(matches!(
        poller.poll().await,
        Err(PollError::Refused { .. })
    ));
    assert!(matches!(poller.poll().await, Err(PollError::Transport(_))));
    assert_eq!(given(), 2);
}

const TABLE_HEAD: &str = "| stage | live before | live peak | live after | RSS before | RSS peak | RSS after | RSS trimmed | trim took | stage took | longest worker step |\n|---|---|---|---|---|---|---|---|---|---|---|";

/// The list named by `BROCA_MODEL_LIST` (a saved copy of a real one), or the made-up one.
fn measured_list(edition: usize) -> serde_json::Value {
    let Ok(path) = std::env::var("BROCA_MODEL_LIST") else {
        return model_list(REAL_ROWS, edition);
    };
    let mut list: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    list["catalog_version"] =
        serde_json::json!(list["catalog_version"].as_i64().unwrap() + edition as i64);
    list["trust_id"].take();
    list.as_object_mut().unwrap().remove("trust_id");
    if edition > 0 {
        let models = list["models"].as_object_mut().unwrap();
        for facts in models.values_mut().step_by(50) {
            facts["limit.context"] = serde_json::json!(123_456 + edition);
        }
    }
    list
}

/// What three polls cost: into an empty module, of a changed list, and of the same list again.
/// Run it built optimized; the test-only features of the dependencies refuse a build without
/// debug assertions:
///
/// ```text
/// CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo nextest run --cargo-profile release \
///     -p broca-module-serve --lib --run-ignored only \
///     -E 'test(measure_model_list)' --no-capture
/// ```
#[test]
#[ignore = "a measurement: run it built optimized, see its docs"]
fn measure_model_list_polls() {
    let dir = test_dir();
    let route = Arc::new(PagedRoute::default());
    for edition in [0, 1, 1] {
        route.serve(&dir, &measured_list(edition), PAGE_BYTES);
    }
    let requests = route.pages.lock().unwrap().len();
    broca_memory_relief::release_freed_memory();
    let all = Counting::start();
    let runtime = counted_runtime(all.group());
    let cache = Arc::new(CatalogCache::open(dir.join("fusiform-lkg.json")));
    let poller = CatalogPoller::with_route(route, identity(), cache.clone());
    count_list_thread(&poller, all.group());
    println!("{requests} pages for three polls, in MiB\n{TABLE_HEAD}");
    for name in [
        "first poll",
        "poll of a changed list",
        "poll of the same list",
    ] {
        report(&all, name, || {
            let (result, step) = runtime.block_on(longest_step(poller.poll_background()));
            (result.unwrap(), step)
        });
    }
    let snapshot = cache.snapshot().unwrap();
    println!(
        "{} models published, {} rows excluded",
        snapshot.published_models().count(),
        cache.health(0).unwrap().rows_excluded
    );
}

/// Whether resident memory grows from poll to poll when each runs on other threads, as polls half
/// an hour apart do: malloc keeps a part of the heap per thread. See
/// [`measure_model_list_polls`].
#[test]
#[ignore = "a measurement: run it built optimized, see its docs"]
fn measure_model_list_polls_on_changing_threads() {
    let dir = test_dir();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .thread_keep_alive(Duration::from_millis(1))
        .enable_all()
        .build()
        .unwrap();
    let route = Arc::new(PagedRoute::default());
    let cache = Arc::new(CatalogCache::open(dir.join("fusiform-lkg.json")));
    let poller = CatalogPoller::with_route(route.clone(), identity(), cache);
    println!("| poll | RSS before | RSS after | RSS trimmed |\n|---|---|---|---|");
    for edition in 0..20 {
        route.serve(&dir, &measured_list(edition), PAGE_BYTES);
        broca_memory_relief::release_freed_memory();
        let before = resident();
        // Other work takes some of the threads, so the poll can't always have the same ones.
        for busy in 0..edition % 8 {
            runtime.spawn(async move {
                std::thread::sleep(Duration::from_millis(100 + busy as u64));
                let _ = tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_millis(400));
                })
                .await;
            });
        }
        let poller = poller.clone();
        runtime
            .block_on(runtime.spawn(async move { poller.poll_background().await }))
            .unwrap()
            .unwrap();
        let after = resident();
        broca_memory_relief::release_freed_memory();
        println!(
            "| {edition} | {before:.1} | {after:.1} | {:.1} |",
            resident()
        );
    }
}

/// What the start from the saved copy costs. See [`measure_model_list_polls`].
#[test]
#[ignore = "a measurement: run it built optimized, see its docs"]
fn measure_model_list_start_from_the_saved_copy() {
    let path = test_dir().join("fusiform-lkg.json");
    let mut saved = broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    // A real list is already in the saved copy's form. Copying it, not parsing it here, leaves
    // the heap as a start finds it.
    match std::env::var("BROCA_MODEL_LIST") {
        Ok(real) => {
            std::io::copy(&mut std::fs::File::open(real).unwrap(), &mut saved).unwrap();
        }
        Err(_) => serde_json::to_writer(&saved, &model_list(REAL_ROWS, 0)).unwrap(),
    }
    drop(saved);
    broca_memory_relief::release_freed_memory();
    let all = Counting::start();
    println!("{TABLE_HEAD}");
    let cache = report(&all, "start from the saved copy", || {
        (CatalogCache::open(&path), Duration::ZERO)
    });
    assert!(cache.snapshot().is_ok(), "{:?}", cache.lkg_load_error());
}

/// What giving pages back costs a busy module: hundreds of MiB live in small blocks with free
/// blocks between them, and another thread that keeps allocating meanwhile.
#[test]
#[ignore = "a measurement: run it built optimized, see its docs"]
fn measure_release_with_a_large_live_heap() {
    println!("| live | RSS before | RSS after | release took | again | another thread's longest allocation: idle | during |\n|---|---|---|---|---|---|---|");
    for live_mib in [100, 300, 600] {
        // Eight threads allocate, so the blocks spread over several malloc arenas.
        let held: Vec<Vec<Vec<u8>>> = (0..8)
            .map(|_| {
                std::thread::spawn(move || {
                    let mut blocks: Vec<Vec<u8>> = (0..live_mib * 1024 * 1024 / 8 / 256)
                        .map(|block| vec![1u8; 64 + block * 37 % 900])
                        .collect();
                    // Free runs of blocks as a finished list does, leaving about half.
                    let mut block = 0;
                    blocks.retain(|_| {
                        block += 1;
                        block / 64 % 2 == 0
                    });
                    blocks
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        let live: usize = held.iter().flatten().map(Vec::len).sum();
        let stop = Arc::new(AtomicBool::new(false));
        let releasing = Arc::new(AtomicBool::new(false));
        let other = std::thread::spawn({
            let (stop, releasing) = (stop.clone(), releasing.clone());
            move || {
                let mut longest = [Duration::ZERO; 2];
                while !stop.load(Ordering::Relaxed) {
                    let during = releasing.load(Ordering::Relaxed);
                    let began = Instant::now();
                    drop(std::hint::black_box(vec![0u8; 2_000]));
                    let slot = &mut longest[usize::from(during)];
                    *slot = (*slot).max(began.elapsed());
                }
                longest
            }
        });
        std::thread::sleep(Duration::from_millis(100));
        let before = resident();
        releasing.store(true, Ordering::Relaxed);
        let began = Instant::now();
        broca_memory_relief::release_freed_memory();
        let first = began.elapsed();
        let after = resident();
        let began = Instant::now();
        broca_memory_relief::release_freed_memory();
        let second = began.elapsed();
        stop.store(true, Ordering::Relaxed);
        let [idle, during] = other.join().unwrap();
        println!(
            "| {:.0} | {before:.0} | {after:.0} | {first:.1?} | {second:.1?} | {idle:.1?} | {during:.1?} |",
            live as f64 / MIB
        );
        drop(held);
    }
}
