//! A queued send whose turn comes while something stored for its run can't be read. When that
//! passes, the send stays in the queue and its run starts later; when it can't, the send ends.

use std::sync::atomic::{AtomicBool, Ordering};

use broca_session_loop::parts::MemoryParts;
use broca_session_store::record::PartKind;
use serde_json::{json, Value};

use super::saved_reset_wait_tests::{is_pending, started_and_ended, Fixture, Serving, START};
use super::tests::{idle, plan_manifest, send_planned, texts, untooled};
use super::*;

const TEN_MINUTES: u64 = 10 * 60_000;

/// Parts of which the one that holds `text` can't be read while `failing` is set.
pub(super) struct Failing {
    inner: MemoryParts,
    text: &'static str,
    failing: Arc<AtomicBool>,
    /// Whether that part is damaged. Otherwise the read fails for the moment.
    damaged: bool,
}

impl Failing {
    /// Parts of which the one that holds `text` can't be read while the flag beside them is set.
    pub(super) fn of(text: &'static str, damaged: bool) -> (SharedParts, Arc<AtomicBool>) {
        let failing = Arc::new(AtomicBool::new(false));
        let parts = SharedParts::new(Box::new(Self {
            inner: MemoryParts::default(),
            text,
            failing: failing.clone(),
            damaged,
        }));
        (parts, failing)
    }

    fn fails(&self, value: &Value) -> bool {
        self.failing.load(Ordering::SeqCst) && value == &json!(self.text)
    }
}

impl Parts for Failing {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        self.get_checked(part).map_err(String::from)
    }

    fn get_checked(&self, part: &PartRef) -> Result<Value, PartReadError> {
        let value = self.inner.get_checked(part)?;
        if !self.fails(&value) {
            return Ok(value);
        }
        Err(if self.damaged {
            PartReadError::Damaged("test: the part is damaged".into())
        } else {
            PartReadError::Transient("test: too many open files".into())
        })
    }
}

/// The parts of another store, none of which can be read for the moment while the flag beside them is
/// set.
pub(super) struct Interrupted {
    inner: SharedParts,
    failing: Arc<AtomicBool>,
}

impl Interrupted {
    pub(super) fn over(inner: SharedParts) -> (SharedParts, Arc<AtomicBool>) {
        let failing = Arc::new(AtomicBool::new(false));
        let parts = SharedParts::new(Box::new(Self {
            inner,
            failing: failing.clone(),
        }));
        (parts, failing)
    }
}

impl Parts for Interrupted {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        self.get_checked(part).map_err(String::from)
    }

    fn get_checked(&self, part: &PartRef) -> Result<Value, PartReadError> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(PartReadError::Transient("test: too many open files".into()));
        }
        self.inner.get_checked(part)
    }
}

/// A plan whose system text is `text`, with every member that a plan must have: a run reads them
/// again when it applies a later plan.
pub(super) fn plan(identity: &str, text: &str) -> broca_records::record::PlanManifest {
    let composition = json!({"providers": [], "step_transform_items": []});
    let body = json!({
        "tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    let mut manifest = plan_manifest(identity, body);
    manifest.system_text = text.into();
    manifest
}

pub(super) async fn refresh(
    commands: &super::tests::Commands,
    manifest: broca_records::record::PlanManifest,
) {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: "immediately".into(),
            manifest: Box::new(manifest),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .unwrap();
    let answer = answer.await.unwrap();
    assert!(
        matches!(answer, crate::actor::SessionRefreshOutcome::Accepted { .. }),
        "{answer:?}"
    );
}

/// A session that ran once under the plan "first text", took a refresh to "second text", and was
/// closed with two messages in its queue. Then it is opened again, with the part that holds `text`
/// unreadable.
async fn reopened_with_unreadable(
    label: &str,
    text: &'static str,
    damaged: bool,
) -> (Fixture, Serving, Arc<AtomicBool>) {
    let (parts, failing) = Failing::of(text, damaged);
    let mut fixture = Fixture::new(label);
    fixture.parts = parts;
    let serving = fixture.serve(vec![], &["hello"], None, false).await;
    let first = send_planned(
        &serving.commands,
        "r1",
        untooled("first"),
        "plan-1",
        Some(plan("plan-1", "first text")),
    )
    .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    idle(&serving.commands).await;
    refresh(&serving.commands, plan("plan-2", "second text")).await;
    let mut session = serving.close().await;
    for (id, text) in [("sub-m1", "one"), ("sub-m2", "two")] {
        let queued = queue::queued_send(
            id,
            None,
            &untooled(text),
            &Default::default(),
            Default::default(),
            None,
            &mut fixture.parts.clone(),
        )
        .unwrap();
        session
            .append(&[Record::QueuedSend(queued)], true)
            .await
            .unwrap();
    }
    drop(session);
    failing.store(true, Ordering::SeqCst);
    let serving = fixture
        .serve(vec![], &["one done", "two done"], None, true)
        .await;
    idle(&serving.commands).await;
    (fixture, serving, failing)
}

/// The plan that the session began with is read to build a queued send's run, and the one that
/// waits to be applied is read to prepare it. A read of either that fails for a moment costs no
/// message: both run, in their order, once the part can be read again.
#[tokio::test]
async fn a_queued_send_outlasts_a_plan_that_cannot_be_read_for_a_moment() {
    for (label, text) in [("first", "first text"), ("pending", "second text")] {
        let (fixture, serving, failing) =
            reopened_with_unreadable(&format!("unreadable-{label}"), text, false).await;
        fixture.time(START + 2_000);
        serving.stays_asked(0).await;
        failing.store(false, Ordering::SeqCst);
        fixture.time(START + 2_000 + 60_000);
        serving.until_asked(2).await;
        assert_eq!(serving.asked_runs(), ["m1", "m2"], "{label}");
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, ["r1", "m1", "m2"], "{label}");
        assert!(ended.is_empty(), "{label}: {ended:?}");
    }
}

/// A plan that can't ever be read again holds up no queue: each message ends at once.
#[tokio::test]
async fn a_queued_send_ends_when_its_plan_is_damaged() {
    for (label, text) in [("first", "first text"), ("pending", "second text")] {
        let (_fixture, serving, _failing) =
            reopened_with_unreadable(&format!("damaged-{label}"), text, true).await;
        serving.stays_asked(0).await;
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, ["r1"], "{label}");
        let ids: Vec<_> = ended.iter().map(|end| end.submission_id.as_str()).collect();
        assert_eq!(ids, ["sub-m1", "sub-m2"], "{label}");
        for end in &ended {
            let failure = end.failure.as_ref().unwrap();
            let words = failure["error"]["message"].as_str().unwrap();
            assert!(!words.contains("Transient("), "{label}: {words}");
        }
    }
}

/// A read that goes on failing doesn't keep the message for ever: after ten minutes its sender
/// learns that it can send the words again.
#[tokio::test]
async fn a_queued_send_ends_when_its_plan_stays_unreadable() {
    let (fixture, serving, _failing) =
        reopened_with_unreadable("unreadable-for-good", "second text", false).await;
    let queued = || async {
        let view = Session::view(
            fixture.backend,
            broca_session_store::backend::SessionAddr(super::tests::ADDR.into()),
            &super::tests::triple(),
            &super::tests::deployment(),
        )
        .await
        .unwrap();
        view.operations.queue.len()
    };
    assert_eq!(queued().await, 2);
    // No try takes more of the ten minutes than its delay, so the clock goes on in such steps.
    let mut now = START;
    while queued().await == 2 {
        assert!(now < START + 3 * TEN_MINUTES, "the message waits for ever");
        now += 60_000;
        fixture.time(now);
        serving.stays_asked(0).await;
    }
    let (_, ended) = started_and_ended(&serving.close().await).await;
    let failure = ended[0].failure.as_ref().unwrap();
    assert_eq!(ended[0].submission_id, "sub-m1");
    assert_eq!(failure["error"]["class"], "transient");
    assert_eq!(failure["error"]["provider_code"], "transient");
}

/// Parts whose store can't tell, while `failing` is set, whether it holds a run's response format
/// already, so that it can't be stored either.
struct Unstorable {
    inner: MemoryParts,
    failing: Arc<AtomicBool>,
    damaged: bool,
}

impl Parts for Unstorable {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.put_checked(kind, value).map_err(String::from)
    }

    fn put_checked(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, PartReadError> {
        if kind != PartKind::ResponseFormat || !self.failing.load(Ordering::SeqCst) {
            return self.inner.put_checked(kind, value);
        }
        Err(if self.damaged {
            PartReadError::Damaged("test: the part is damaged".into())
        } else {
            PartReadError::Transient("test: too many open files".into())
        })
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        self.inner.get(part)
    }

    fn get_checked(&self, part: &PartRef) -> Result<Value, PartReadError> {
        self.inner.get_checked(part)
    }
}

/// A run stores its settings before its start, which looks each one up first. When that look fails
/// for a moment, while everything else of the chat can be read, the message stays and runs once. A
/// setting that is damaged for good ends it.
#[tokio::test]
async fn a_queued_send_outlasts_a_setting_that_cannot_be_looked_up_for_a_moment() {
    for damaged in [false, true] {
        let failing = Arc::new(AtomicBool::new(true));
        let mut fixture = Fixture::new(&format!("unstorable-{damaged}"));
        fixture.parts = SharedParts::new(Box::new(Unstorable {
            inner: MemoryParts::default(),
            failing: failing.clone(),
            damaged,
        }));
        let serving = fixture.serve(vec![], &["done"], None, false).await;
        is_pending(&serving.message("m1", "one").await, "m1");
        serving.until_asked(1).await;
        failing.store(false, Ordering::SeqCst);
        fixture.time(START + 2_000);
        if damaged {
            serving.stays_asked(1).await;
        } else {
            serving.until_asked(2).await;
        }
        let session = serving.close().await;
        let (started, ended) = started_and_ended(&session).await;
        if damaged {
            assert!(started.is_empty(), "{started:?}");
            let failure = ended[0].failure.as_ref().unwrap();
            assert_eq!(failure["error"]["class"], "permanent");
        } else {
            assert_eq!(started, ["m1"]);
            assert!(ended.is_empty(), "{ended:?}");
            assert_eq!(texts(&session).await, ["one", "done"]);
        }
    }
}
