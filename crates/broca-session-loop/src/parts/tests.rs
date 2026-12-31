//! The decoded-part cache: one decode per part and type while any holder keeps the value.

use std::sync::Arc;

use broca_protocol::request::Tool;
use serde_json::{json, Value};

use super::*;

#[test]
fn step_spend_question_refusal_is_transient_but_replay_conflict_is_damage() {
    use broca_session_store::session::SessionError;

    assert!(matches!(
        PartReadError::session(&SessionError::StepSpendQuestionRefused("not admitted")),
        PartReadError::Transient(_)
    ));
    assert!(matches!(
        PartReadError::session(&SessionError::StepSpendQuestionFold("contradictory record")),
        PartReadError::Damaged(_)
    ));
}

/// A shared store in memory holding a tool list and a render config, and the parts naming them.
fn store() -> (SharedParts, PartRef, PartRef) {
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    let tools = parts
        .put(
            PartKind::Tools,
            &json!([{"name": "read", "description": "reads", "input_schema": {"type": "object"}}]),
        )
        .unwrap();
    let render_config = parts
        .put(
            PartKind::RenderConfig,
            &json!({
                "family": "test",
                "structured_output": {
                    "mode": "final_text",
                    "name": "result",
                    "schema_jcs": "{}",
                    "enforcement": "enforced",
                    "delivery": "strict",
                },
            }),
        )
        .unwrap();
    (parts, tools, render_config)
}

#[test]
fn a_part_in_use_is_decoded_once_and_shared() {
    let (parts, tools, _) = store();
    let before = decodes_on_this_thread();
    let first = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    let second = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(decodes_on_this_thread() - before, 1);
    // Another handle on the same store shares the same value.
    let other = SharedParts::new(Box::new(parts.clone()));
    assert!(Arc::ptr_eq(
        &first,
        &shared::<Vec<Tool>, _>(&other, &tools).unwrap()
    ));
    assert_eq!(decodes_on_this_thread() - before, 1);
}

#[test]
fn open_reads_keep_decodes_within_both_cache_limits() {
    let (parts, _, _) = store();
    let reads = OpenReadParts(&parts).decoded().unwrap();
    let key = |n| Digest([n; 32]);
    let decode = |n, bytes| {
        reads
            .get_or_decode_for_read(key(n), || Ok(n), |_| bytes)
            .unwrap()
    };
    let first = Arc::downgrade(&decode(0, 0));
    for n in 1..=KEPT_DECODES {
        decode(u8::try_from(n).unwrap(), 0);
    }
    assert!(
        first.upgrade().is_none(),
        "the entry limit evicted the oldest decode"
    );

    let estimated = KEPT_DECODE_BYTES / 2;
    let first = Arc::downgrade(&decode(100, estimated));
    let second = Arc::downgrade(&decode(101, estimated));
    assert!(
        first.upgrade().is_none(),
        "the byte limit evicted the oldest decode"
    );
    assert!(second.upgrade().is_some());
    let oversized = Arc::downgrade(&decode(102, KEPT_DECODE_BYTES));
    assert!(
        oversized.upgrade().is_none(),
        "one oversized decode is never kept"
    );
    assert!(
        second.upgrade().is_some(),
        "an oversized decode does not evict an existing decode"
    );
}

#[test]
fn a_part_decoded_as_two_types_is_two_entries() {
    let (parts, tools, _) = store();
    let before = decodes_on_this_thread();
    let typed = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    let value = shared::<Value, _>(&parts, &tools).unwrap();
    assert_eq!(decodes_on_this_thread() - before, 2);
    assert_eq!(typed.len(), 1);
    assert!(value.is_array());
    assert_eq!(parts.decoded().unwrap().len(), 2);
}

#[test]
fn a_value_is_freed_with_its_last_holder_and_decoded_once_more_when_read_again() {
    let (parts, tools, render_config) = store();
    let before = decodes_on_this_thread();
    let first = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    let freed = Arc::downgrade(&first);
    drop(first);
    assert!(
        freed.upgrade().is_none(),
        "the value is freed with its holder"
    );
    // The dead entry stays until the next insert removes it.
    let cache = parts.decoded().unwrap();
    assert_eq!(cache.len(), 1);
    let config = shared::<Value, _>(&parts, &render_config).unwrap();
    assert_eq!(cache.len(), 1, "the insert removed the dead entry");
    let again = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    assert_eq!(decodes_on_this_thread() - before, 3);
    assert!(Arc::ptr_eq(
        &again,
        &shared::<Vec<Tool>, _>(&parts, &tools).unwrap()
    ));
    assert_eq!(decodes_on_this_thread() - before, 3);
    drop(config);
}

#[test]
fn the_deployments_parts_are_shared_by_every_handle_on_them() {
    let mut deployment = DeploymentParts::default();
    let tools = deployment
        .put(
            PartKind::Tools,
            &json!([{"name": "read", "description": "reads", "input_schema": {}}]),
        )
        .unwrap();
    // Two sessions' actors, each with its own handle on the deployment's parts.
    let first = SharedParts::new(Box::new(deployment.clone()));
    let second = SharedParts::new(Box::new(deployment.clone()));
    let before = decodes_on_this_thread();
    let held = shared::<Vec<Tool>, _>(&first, &tools).unwrap();
    assert!(Arc::ptr_eq(
        &held,
        &shared::<Vec<Tool>, _>(&second, &tools).unwrap()
    ));
    assert_eq!(decodes_on_this_thread() - before, 1);
}

#[test]
fn a_store_without_a_cache_decodes_on_every_read() {
    let mut parts = MemoryParts::default();
    let tools = parts.put(PartKind::Tools, &json!([])).unwrap();
    let before = decodes_on_this_thread();
    let first = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    let second = shared::<Vec<Tool>, _>(&parts, &tools).unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(decodes_on_this_thread() - before, 2);
}

/// A run that downgrades its render config takes a value of its own: a second run reading the
/// same part gets the config as decoded, whether a third holder keeps the shared value alive
/// (the downgrade copies it) or the downgrading run was its only holder (the downgrade takes
/// the value out of the cache, and the second read decodes it again).
#[test]
fn a_downgraded_render_config_leaves_the_shared_value_as_decoded() {
    for third_holder in [true, false] {
        let (parts, _, render_config) = store();
        let decoded = parts.get(&render_config).unwrap();
        let mut downgrading = shared::<Value, _>(&parts, &render_config).unwrap();
        let third = third_holder.then(|| Arc::clone(&downgrading));
        crate::run::downgrade_render_config(&mut downgrading);
        assert_ne!(
            *downgrading, decoded,
            "the downgrade changed the run's config"
        );
        let before = decodes_on_this_thread();
        let second = shared::<Value, _>(&parts, &render_config).unwrap();
        assert_eq!(*second, decoded, "third holder: {third_holder}");
        assert!(!Arc::ptr_eq(&second, &downgrading));
        match &third {
            Some(third) => {
                assert!(Arc::ptr_eq(&second, third));
                assert_eq!(decodes_on_this_thread(), before);
            }
            None => assert_eq!(decodes_on_this_thread() - before, 1),
        }
    }
}

/// A setup store in memory that counts its reads.
#[derive(Default)]
struct Counting {
    parts: std::sync::Mutex<BTreeMap<Digest, Arc<[u8]>>>,
    reads: std::sync::atomic::AtomicUsize,
}

impl StoredParts for Counting {
    fn read(&self, digest: &Digest) -> Result<Option<Arc<[u8]>>, String> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.parts.lock().unwrap().get(digest).cloned())
    }
}

/// A system text of about `len` bytes, different for each `n`.
fn text(n: usize, len: usize) -> Value {
    json!(format!("{n:08}{}", "x".repeat(len)))
}

/// A deployment over a store holds a stored part only once a session names it, and reads it
/// from the store once while it stays held.
#[test]
fn a_stored_part_is_read_when_named_and_then_held() {
    let store = Arc::new(Counting::default());
    let (bytes, digest) = canonical(&text(1, 100)).unwrap();
    store.parts.lock().unwrap().insert(digest, bytes.into());
    let deployment = DeploymentParts::stored(store.clone());
    assert_eq!(
        deployment.held_bytes(),
        0,
        "nothing is held before a part is named"
    );
    let part = PartRef {
        kind: PartKind::SystemText,
        digest,
    };
    assert_eq!(deployment.get(&part).unwrap(), text(1, 100));
    assert_eq!(deployment.get(&part).unwrap(), text(1, 100));
    assert_eq!(store.reads.load(std::sync::atomic::Ordering::Relaxed), 1);
    let missing = PartRef {
        kind: PartKind::SystemText,
        digest: canonical(&text(2, 100)).unwrap().1,
    };
    assert_eq!(deployment.get(&missing).unwrap_err(), "setup part missing");
}

/// Putting a part the store already holds lists nothing for a writer to store.
#[test]
fn putting_a_stored_part_leaves_nothing_to_store() {
    let store = Arc::new(Counting::default());
    let (bytes, digest) = canonical(&text(1, 100)).unwrap();
    store.parts.lock().unwrap().insert(digest, bytes.into());
    let mut deployment = DeploymentParts::stored(store);
    deployment.put(PartKind::SystemText, &text(1, 100)).unwrap();
    assert!(deployment.unstored().is_empty());
    deployment.put(PartKind::SystemText, &text(2, 100)).unwrap();
    assert_eq!(deployment.unstored().len(), 1);
}

/// Held parts stay within [`HELD_PART_BYTES`], the least recently named dropped first and read
/// again when named; a part not yet stored is kept, whatever it weighs, until a writer stores it.
#[test]
fn held_parts_stay_within_their_bound_and_unstored_ones_are_kept() {
    let store = Arc::new(Counting::default());
    let mut deployment = DeploymentParts::stored(store.clone());
    let size = HELD_PART_BYTES / 8;
    let parts: Vec<PartRef> = (0..20)
        .map(|n| {
            deployment
                .put(PartKind::SystemText, &text(n, size))
                .unwrap()
        })
        .collect();
    assert_eq!(
        deployment.unstored().len(),
        20,
        "nothing stored yet, so all are kept"
    );
    assert!(deployment.held_bytes() > 2 * HELD_PART_BYTES);
    for (part, bytes) in deployment.unstored() {
        store
            .parts
            .lock()
            .unwrap()
            .insert(part.digest, bytes.into());
    }
    deployment.mark_stored(&parts);
    assert!(deployment.unstored().is_empty());
    assert!(
        deployment.held_bytes() <= HELD_PART_BYTES,
        "{} bytes held",
        deployment.held_bytes()
    );
    // The newest are held; the oldest were dropped and are read from the store again.
    let reads = || store.reads.load(std::sync::atomic::Ordering::Relaxed);
    let before = reads();
    assert_eq!(deployment.get(&parts[19]).unwrap(), text(19, size));
    assert_eq!(reads(), before, "the newest part is still held");
    assert_eq!(deployment.get(&parts[0]).unwrap(), text(0, size));
    assert_eq!(reads(), before + 1, "the oldest is read again");
    // The usage the memory report shows counts that read as one the bound caused, and both
    // gets as decodes.
    let usage = deployment.usage().unwrap();
    assert_eq!(usage.store_reads, 1);
    assert_eq!(usage.reads_after_eviction, 1);
    assert_eq!(usage.decodes, 2);
    assert!(usage.held_bytes <= HELD_PART_BYTES as u64);
    assert_eq!(usage.unstored_bytes, 0);
    // A part never held before is read from the store without counting as dropped.
    let (bytes, digest) = canonical(&text(99, 10)).unwrap();
    store.parts.lock().unwrap().insert(digest, bytes.into());
    deployment
        .get(&PartRef {
            kind: PartKind::SystemText,
            digest,
        })
        .unwrap();
    let usage = deployment.usage().unwrap();
    assert_eq!(usage.store_reads, 2);
    assert_eq!(usage.reads_after_eviction, 1);
}

/// A store whose reads fail for the moment while `failing` is set.
struct Failing {
    inner: MemoryParts,
    failing: std::sync::atomic::AtomicBool,
}

impl Parts for Failing {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        self.get_checked(part).map_err(String::from)
    }

    fn get_checked(&self, part: &PartRef) -> Result<Value, PartReadError> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(PartReadError::Transient("too many open files".into()));
        }
        self.inner.get_checked(part)
    }
}

/// What reads several parts and reports a failure in words alone still tells whether reading them
/// again can succeed.
#[test]
fn a_checked_read_tells_a_failed_read_from_a_missing_or_useless_part() {
    let mut parts = Failing {
        inner: MemoryParts::default(),
        failing: false.into(),
    };
    let text = parts.put(PartKind::SystemText, &json!("text")).unwrap();
    let read = |parts: &Failing, part: &PartRef| {
        read_checked(parts, |parts| {
            let value = shared_value(parts, part)?;
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| "not a text".to_owned())
        })
    };
    assert_eq!(read(&parts, &text).unwrap(), "text");
    let missing = PartRef {
        kind: PartKind::SystemText,
        digest: Digest([7; 32]),
    };
    assert!(matches!(
        read(&parts, &missing),
        Err(PartReadError::Damaged(_))
    ));
    let number = parts.put(PartKind::SystemText, &json!(7)).unwrap();
    assert!(matches!(
        read(&parts, &number),
        Err(PartReadError::Damaged(text)) if text == "not a text"
    ));
    parts.failing = true.into();
    for part in [&text, &missing, &number] {
        assert!(matches!(
            read(&parts, part),
            Err(PartReadError::Transient(_))
        ));
    }
}

/// A setup store whose next reads fail for the moment, as many of them as it says.
struct Stumbling(std::sync::atomic::AtomicUsize);

impl StoredParts for Stumbling {
    fn read(&self, digest: &Digest) -> Result<Option<Arc<[u8]>>, String> {
        self.read_checked(digest).map_err(String::from)
    }

    fn read_checked(&self, _: &Digest) -> Result<Option<Arc<[u8]>>, PartReadError> {
        let left = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            });
        match left {
            Ok(_) => Err(PartReadError::Transient("too many open files".into())),
            Err(_) => Ok(None),
        }
    }
}

/// A part is looked up before it is stored. When that look fails, the error says that storing it
/// can succeed later; one failed read that succeeds at once again is no error.
#[test]
fn a_part_that_cannot_be_looked_up_for_a_moment_can_be_stored_later() {
    let store = |failures: usize| DeploymentParts::stored(Arc::new(Stumbling(failures.into())));
    let put = {
        let value = json!("text");
        move |parts: &mut DeploymentParts| parts.put_checked(PartKind::SystemText, &value)
    };
    assert!(put(&mut store(1)).is_ok());
    let mut parts = store(2);
    assert!(matches!(put(&mut parts), Err(PartReadError::Transient(_))));
    assert!(put(&mut parts).is_ok());
}

/// A restore boundary refused for an unfinished run or a non-empty queue left nothing written
/// and can succeed once the run ends or the queue drains, so it isn't damage.
#[test]
fn a_restore_boundary_refusal_is_transient_not_damage() {
    let error = broca_session_store::session::SessionError::RestoreBoundaryRefused(
        "the latest run is unfinished",
    );
    assert!(matches!(
        PartReadError::session(&error),
        PartReadError::Transient(_)
    ));
}
