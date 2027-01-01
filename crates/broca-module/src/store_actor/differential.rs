//! Sends through the store actor over the new loop and a scripted provider, each reply, stream
//! and read pinned (see `broca_test_support::pins`). A step receipt's `ref` is a minted message
//! id and is pinned as `<message>` (see `step_ref_minted`).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::{AllowAll, FileLeaseStore, OutputEvent, RunError};
use broca_protocol::content::ContentBlock;
use broca_protocol::{BindIdentity, NormalizedEvent, RunId, SubmissionRequest};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::session::Session;
use tokio::sync::{mpsc, Notify};

use super::tests::{auth_failure, executor, request, text_step, texts, Gated};
use crate::actor::{LineageStatus, SendKey, SendOutcome};
use crate::executor::{RunExecutor, RunKind};
use crate::registry::LineageRegistry;

/// Turns async test functions that take a `Cipher` into tests run once in each mode, as the
/// session store's own tests are: each named function `f` becomes the tests `f::encrypted` and
/// `f::plain`, whose module creates session-store sessions in that mode. A test function left out
/// of the list is never called, which the build refuses as dead code, so no test is silently
/// dropped.
macro_rules! cipher_tests {
    ($($name:ident),+ $(,)?) => {
        $(
            mod $name {
                #[tokio::test]
                async fn encrypted() {
                    super::$name(broca_session_store::keys::Cipher::XChaCha20Poly1305).await;
                }

                #[tokio::test]
                async fn plain() {
                    super::$name(broca_session_store::keys::Cipher::None).await;
                }
            }
        )+
    };
}

/// A fresh scratch folder for a module.
fn scratch_dir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-actor-differential-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// One step of a scenario.
enum Step {
    Send {
        run_id: &'static str,
        text: &'static str,
        key: Option<&'static str>,
        route_decision: Option<&'static str>,
        /// Changes the request before it is sent, the same on both sides.
        tweak: Option<fn(&mut SubmissionRequest)>,
        delivery: broca_protocol::Delivery,
        /// The session label the send names.
        class: Option<&'static str>,
    },
    /// Retracts the queued send `submission_id` on both sides; the replies must be equal.
    Retract(&'static str),
    /// Lets the gated first model step through on both sides.
    Release,
    /// Waits until both sessions are idle.
    Idle,
}

fn send(run_id: &'static str, text: &'static str) -> Step {
    Step::Send {
        run_id,
        text,
        key: None,
        route_decision: None,
        tweak: None,
        delivery: broca_protocol::Delivery::Queue,
        class: None,
    }
}

/// A send keyed by the caller's `send_id` `key`, whose run id is `r-<key>` as the serve layer
/// derives it.
fn keyed(key: &'static str, text: &'static str) -> Step {
    Step::Send {
        run_id: Box::leak(format!("r-{key}").into_boxed_str()),
        text,
        key: Some(key),
        route_decision: None,
        tweak: None,
        delivery: broca_protocol::Delivery::Queue,
        class: None,
    }
}

fn labelled(mut step: Step, label: &'static str) -> Step {
    if let Step::Send { class, .. } = &mut step {
        *class = Some(label);
    }
    step
}

fn routed(mut step: Step, decision: &'static str) -> Step {
    if let Step::Send { route_decision, .. } = &mut step {
        *route_decision = Some(decision);
    }
    step
}

fn steered(mut step: Step) -> Step {
    if let Step::Send { delivery, .. } = &mut step {
        *delivery = broca_protocol::Delivery::Steer;
    }
    step
}

fn interrupting(mut step: Step) -> Step {
    if let Step::Send { delivery, .. } = &mut step {
        *delivery = broca_protocol::Delivery::Interrupt;
    }
    step
}

fn tweaked(mut step: Step, change: fn(&mut SubmissionRequest)) -> Step {
    if let Step::Send { tweak, .. } = &mut step {
        *tweak = Some(change);
    }
    step
}

/// `outcome` with the `ref` of a `step` receipt replaced by `"<message>"`: it names the stored
/// message, whose id is minted from this session's writer generation and differs every run. A
/// `turn` receipt's `ref` still names its run.
fn step_ref_minted(mut outcome: SendOutcome) -> SendOutcome {
    if let SendOutcome::Finished {
        delivered: Some(delivered),
        ..
    }
    | SendOutcome::Active {
        delivered: Some(delivered),
        ..
    }
    | SendOutcome::Paused {
        delivered: Some(delivered),
        ..
    } = &mut outcome
    {
        if delivered.r#as == cortexkit_role_llm_runner::send::delivered_as::STEP {
            if let Some(reference) = delivered.r#ref.as_mut() {
                *reference = "<message>".into();
            }
        }
    }
    outcome
}

/// Runs `steps` on the store actor over the provider script, the first model step gated when
/// `gated`, and pins each reply (see `broca_test_support::pins`); then pins the session's control
/// stream, its conversation, what each run's start recorded and its reads. Returns the reply to
/// each send, in order.
async fn compare(
    script: Vec<Vec<NormalizedEvent>>,
    gated: bool,
    steps: Vec<Step>,
) -> Vec<SendOutcome> {
    compare_with_render(script, gated, steps, None).await
}

async fn compare_with_render(
    script: Vec<Vec<NormalizedEvent>>,
    gated: bool,
    steps: Vec<Step>,
    render_config: Option<serde_json::Value>,
) -> Vec<SendOutcome> {
    let gate = gated.then(|| Arc::new(Notify::new()));
    // The store actor's setup parts, kept so its session's reads after the steps can name the
    // tools and plans its runs started with.
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut executor = executor(script, gate.clone());
    executor.provider.render_config = render_config;
    let (commands, served, _) = super::tests::actor_with(executor, parts.clone()).await;
    let caller = super::tests::Caller::default();
    let mut answers = Vec::new();
    for (index, step) in steps.into_iter().enumerate() {
        match step {
            Step::Send {
                run_id,
                text,
                key,
                route_decision,
                tweak,
                delivery,
                class,
            } => {
                let send_key = match key {
                    Some(key) => SendKey::SendId(key.into()),
                    None => SendKey::Minted,
                };
                let mut sent = caller.shape(run_id, &send_key, request(text));
                sent.route_decision_id = route_decision.map(str::to_owned);
                if let Some(tweak) = tweak {
                    tweak(&mut sent);
                }
                let reply =
                    super::tests::send_exactly(&commands, run_id, sent, send_key, delivery, class)
                        .await;
                broca_test_support::pin!(
                    format!("step {index}: reply"),
                    step_ref_minted(reply.clone())
                );
                answers.push(reply);
            }
            Step::Retract(submission_id) => {
                let reply = super::tests::retract(&commands, submission_id).await;
                broca_test_support::pin!(format!("step {index}: retraction reply"), reply);
            }
            Step::Release => {
                if let Some(gate) = &gate {
                    gate.notify_one();
                }
            }
            Step::Idle => super::tests::idle(&commands).await,
        }
    }
    streams::pin(&streams::store(&commands).await);
    drop(commands);
    let session: Session<&'static MemoryBackend> = served.await.unwrap();
    broca_test_support::pin!("the conversation", texts(&session).await);
    broca_test_support::pin!(
        "what each run's start recorded",
        store_starts(&session).await
    );
    display_reads(&session, &parts).await;
    answers
}

/// The read modes that add to a reply: display facts, tools, Rich UI stamps, each alone and all
/// together.
const OPTED: [(bool, bool, bool); 4] = [
    (true, false, false),
    (false, true, false),
    (false, false, true),
    (true, true, true),
];

/// The pages read in each mode: the newest, the first message alone, and three from the second.
const PAGES: [(Option<u64>, Option<u64>); 3] =
    [(None, None), (Some(1), Some(1)), (Some(2), Some(3))];

/// A read of `session` from `from`, `limit` messages, opted in as `opted` says.
fn opted_request(
    session: &BindIdentity,
    (from, limit): (Option<u64>, Option<u64>),
    (display, tools, rich_ui): (bool, bool, bool),
) -> crate::serve::SessionReadRequest {
    let mut request = crate::serve::SessionReadRequest::new(session.clone(), from, limit);
    request.include_display_facts = display;
    request.include_tools = tools;
    request.include_rich_ui = rich_ui;
    request
}

/// `session.read` of the store actor's session with what each opt-in adds, on a few pages,
/// each pinned as [`comparable_read`] leaves it.
async fn display_reads(
    session: &Session<&'static MemoryBackend>,
    parts: &broca_session_loop::parts::SharedParts,
) {
    crate::store_export::tests::check(session, parts).await;
    let key = BindIdentity::new("/project", "store-actor", "s1");
    for opted in OPTED {
        for page in PAGES {
            let request = opted_request(&key, page, opted);
            let reply = crate::store_read::serve_view(session, parts, &request)
                .await
                .expect("the store's session reads");
            broca_test_support::pin!(
                format!("display facts, tools, rich ui {opted:?}, page {page:?}"),
                comparable_read(&reply)
            );
        }
    }
}

/// Exports the stored session `key` as a module that hasn't opened it reads it, and checks the
/// messages against its reads.
pub(super) async fn exported(
    registry: &crate::registry::LineageRegistry,
    key: &BindIdentity,
) -> Option<Vec<broca_neutral::NeutralMessage>> {
    let runtime = registry.store_runtime().unwrap();
    let view = runtime.current_view(key).await.unwrap()?;
    let class = runtime.class_of(key).unwrap()?;
    let session: &Session<_> = &view;
    let parts = runtime.parts_for(class, session.head().cipher());
    crate::store_export::tests::check(session, parts).await
}

/// The same reads through a module's registry, each pinned as [`comparable_read`] leaves it.
async fn opted_reads(store: &Module, label: &str) {
    use crate::serve::ServeHandler;
    exported(&store.registry, &store.key).await;
    for opted in OPTED {
        for page in PAGES {
            let reply = store
                .registry
                .read(opted_request(&store.key, page, opted))
                .await
                .expect("the store's session reads");
            broca_test_support::pin!(
                format!("{label}: display facts, tools, rich ui {opted:?}, page {page:?}"),
                comparable_read(&reply)
            );
        }
    }
}

/// A `session.read` reply as JSON, with what each storage keeps for itself taken out: the log
/// identity (`incarnation`), the history version each counts for itself, the subscribe cursor
/// (`head`), each message's id, which each mints in its own form, and each call's key, which
/// names a record of its own log. Wall-clock times, which each run stamps for itself, are kept
/// as whether they're present, and so are call keys.
fn comparable_read(reply: &broca_wire::SessionReadResponse) -> serde_json::Value {
    fn presence(object: &mut serde_json::Map<String, serde_json::Value>, members: &[&str]) {
        for member in members {
            if let Some(value) = object.get_mut(*member) {
                *value = serde_json::json!(!value.is_null());
            }
        }
    }
    let mut value = serde_json::to_value(reply).unwrap();
    for member in ["incarnation", "history_version", "head"] {
        value.as_object_mut().unwrap().remove(member);
    }
    for message in value["messages"].as_array_mut().unwrap() {
        let message = message.as_object_mut().unwrap();
        message.remove("mid");
        presence(message, &["written_at", "created_at", "completed_at"]);
        for list in ["tool_calls", "tool_times", "notices"] {
            for item in message
                .get_mut(list)
                .and_then(serde_json::Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if let Some(item) = item.as_object_mut() {
                    presence(item, &["call_key", "started_at", "finished_at"]);
                }
            }
        }
        if let Some(delivered) = message
            .get_mut("delivered_as")
            .and_then(serde_json::Value::as_object_mut)
        {
            presence(delivered, &["call_key"]);
        }
    }
    value
}

/// What each run's start in `session` recorded about its send.
async fn store_starts(session: &Session<&'static MemoryBackend>) -> Vec<serde_json::Value> {
    use broca_session_store::record::Record;
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(serde_json::json!({
                "run_id": start.run_id,
                "submission_id": start.submission_id,
                "send_id": start.send_id,
                "request_identity_digest": start.request_identity_digest,
                "title": start.title,
                "sent_by": start
                    .run_choices
                    .as_ref()
                    .and_then(|choices| choices.pointer("/record/sent_by"))
                    .cloned(),
                "principal": start.principal,
                "scope": start.scope,
                "session_class": start.session_class,
                "model": start.model,
            })),
            _ => None,
        })
        .collect()
}

fn hello() -> Vec<Vec<NormalizedEvent>> {
    vec![
        super::tests::text_step("a1", "hello"),
        super::tests::text_step("a2", "again"),
    ]
}

#[tokio::test]
async fn two_plain_sends_run_alike() {
    compare(
        hello(),
        false,
        vec![
            send("r1", "first"),
            Step::Idle,
            send("r2", "second"),
            Step::Idle,
        ],
    )
    .await;
}

#[tokio::test]
async fn a_finished_keyed_send_answers_its_retry_alike() {
    compare(
        hello(),
        false,
        vec![keyed("k1", "first"), Step::Idle, keyed("k1", "first")],
    )
    .await;
}

#[tokio::test]
async fn a_retry_with_another_payload_is_refused_alike() {
    compare(
        hello(),
        false,
        vec![keyed("k1", "first"), Step::Idle, keyed("k1", "changed")],
    )
    .await;
}

#[tokio::test]
async fn a_retry_of_the_running_run_is_answered_alike() {
    compare(
        hello(),
        true,
        vec![
            keyed("k1", "first"),
            keyed("k1", "first"),
            Step::Release,
            Step::Idle,
            keyed("k1", "first"),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_retry_of_an_earlier_run_is_answered_alike() {
    compare(
        hello(),
        false,
        vec![
            keyed("k1", "first"),
            Step::Idle,
            send("r2", "second"),
            Step::Idle,
            keyed("k1", "first"),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_running_runs_routing_decision_is_fixed_alike() {
    compare(
        hello(),
        true,
        vec![
            routed(keyed("k1", "first"), "decision-1"),
            routed(keyed("k1", "first"), "decision-2"),
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A run paused for sign-in owns the session: a new send is refused naming it, and a retry of
/// its own send resumes it as the same run, which answers on the step it couldn't send, alike.
#[tokio::test]
async fn a_sign_in_pause_resumes_on_its_retry_alike() {
    let mut steps = vec![auth_failure()];
    steps.extend(hello());
    compare(
        steps,
        false,
        vec![
            keyed("k1", "first"),
            Step::Idle,
            send("r2", "second"),
            keyed("k1", "first"),
            Step::Idle,
            keyed("k1", "first"),
        ],
    )
    .await;
}

/// A send while a run runs is queued, answered `pending`, and runs after that run, alike.
#[tokio::test]
async fn a_send_while_a_run_runs_is_queued_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            send("r2", "second"),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A queued send's retry is `pending`, and one with another payload is refused naming what
/// differs, alike; once it ran, its retry is answered from its run.
#[tokio::test]
async fn a_queued_sends_retry_is_answered_alike() {
    compare(
        hello(),
        true,
        vec![
            keyed("k1", "first"),
            keyed("k2", "second"),
            keyed("k2", "second"),
            keyed("k2", "changed"),
            Step::Release,
            Step::Release,
            Step::Idle,
            keyed("k2", "second"),
        ],
    )
    .await;
}

fn leaves_its_model(request: &mut SubmissionRequest) {
    request.model = broca_protocol::request::ModelHandle::new("stub", "another");
    request.inherit_frozen = [broca_protocol::request::InheritedParam::Model]
        .into_iter()
        .collect();
}

/// A plain send that leaves its model to the session is refused, before and after the session's
/// first run, alike: only a plan's model selection lets a send leave it out, and these sessions
/// have no plan.
#[tokio::test]
async fn a_send_leaving_its_model_to_the_session_runs_alike() {
    compare(
        vec![
            super::tests::text_step("a1", "hello"),
            super::tests::text_step("a2", "again"),
            super::tests::text_step("a3", "once more"),
        ],
        false,
        vec![
            tweaked(send("r0", "too early"), leaves_its_model),
            send("r1", "first"),
            Step::Idle,
            tweaked(send("r2", "second"), leaves_its_model),
            Step::Idle,
        ],
    )
    .await;
}

fn refused_at_admission(request: &mut SubmissionRequest) {
    request.stop_when = vec![broca_protocol::request::StopCondition::StepCount { n: 0 }];
}

/// A queued send whose run admission refuses ends, and the send behind it still runs, alike.
#[tokio::test]
async fn a_queued_send_refused_at_its_drain_ends_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            tweaked(send("r2", "refused"), refused_at_admission),
            send("r3", "third"),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

fn from_core(request: &mut SubmissionRequest) {
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    });
}

/// A send's principal is recorded as its run's sender and principal, for a run started directly
/// and one drained from the queue, alike.
#[tokio::test]
async fn a_sends_principal_is_recorded_alike() {
    compare(
        hello(),
        true,
        vec![
            tweaked(keyed("k1", "first"), from_core),
            tweaked(keyed("k2", "second"), from_core),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A steer while a run runs joins it, answered `active` naming that run, and the run answers it
/// at its next step, alike.
#[tokio::test]
async fn a_steer_joins_the_running_run_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            steered(send("s1", "steered")),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

fn another_model(request: &mut SubmissionRequest) {
    request.model = broca_protocol::request::ModelHandle::new("stub", "another");
}

/// A steer naming a model the running run didn't freeze is refused naming it, alike.
#[tokio::test]
async fn a_steer_with_another_model_is_refused_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            tweaked(steered(send("s1", "steered")), another_model),
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A steer on an idle session starts a run of its own, and a keyed one records its key, alike.
#[tokio::test]
async fn a_steer_on_an_idle_session_starts_a_run_alike() {
    compare(
        hello(),
        false,
        vec![
            steered(send("s1", "steered")),
            Step::Idle,
            steered(keyed("k1", "again")),
            Step::Idle,
        ],
    )
    .await;
}

/// A steer behind a run paused for sign-in is refused naming that run, alike.
#[tokio::test]
async fn a_steer_behind_a_sign_in_pause_is_refused_alike() {
    compare(
        vec![auth_failure()],
        false,
        vec![
            keyed("k1", "first"),
            Step::Idle,
            steered(send("s1", "steered")),
        ],
    )
    .await;
}

/// A queued send is retracted before it runs, a second retraction finds nothing pending, and
/// retracting a send whose run started is too late, alike.
#[tokio::test]
async fn a_queued_send_is_retracted_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            send("r2", "withdrawn"),
            send("r3", "third"),
            Step::Retract("sub-r2"),
            Step::Retract("sub-r2"),
            Step::Release,
            Step::Release,
            Step::Idle,
            Step::Retract("sub-r3"),
            Step::Retract("sub-r1"),
        ],
    )
    .await;
}

pub(super) fn core() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

pub(super) fn head_scope(owner: broca_protocol::BindPrincipal) -> broca_protocol::SendScope {
    broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope: broca_protocol::SessionScope {
            owner,
            agent_id_frozen: false,
            scope_ref: "head-1".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        },
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    })
}

/// Core, sending under its own head scope. The send names no tools: on a scoped session tools
/// come only from a plan.
fn scoped_by_core(request: &mut SubmissionRequest) {
    request.principal = Some(core());
    request.scope = head_scope(core());
    request.tools = None;
}

/// Core under its own head scope, declaring the default request's tools.
fn scoped_with_tools(request: &mut SubmissionRequest) {
    request.principal = Some(core());
    request.scope = head_scope(core());
}

/// Another module, sending under core's head scope.
fn scoped_by_another(request: &mut SubmissionRequest) {
    scoped_by_core(request);
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "magic-context".into(),
    });
}

/// Core, sending with no scope stamp on a daemon that stamps scopes.
fn unstamped_by_core(request: &mut SubmissionRequest) {
    request.principal = Some(core());
    request.scope = broca_protocol::SendScope::Unstamped;
    request.tools = None;
}

/// A first scoped send freezes its scope, and later sends under it run with it, alike. A send
/// from another module under that scope, and an unstamped one, are refused by the session's
/// history, alike.
#[tokio::test]
async fn a_scoped_session_freezes_its_scope_alike() {
    compare(
        hello(),
        false,
        vec![
            tweaked(send("r1", "first"), scoped_by_core),
            Step::Idle,
            tweaked(send("r2", "second"), scoped_by_core),
            Step::Idle,
            tweaked(send("r3", "intruder"), scoped_by_another),
            tweaked(send("r4", "unstamped"), unstamped_by_core),
        ],
    )
    .await;
}

/// A scoped send can't freeze a scope while an unscoped run holds the session, and is refused
/// as busy naming that run, alike.
#[tokio::test]
async fn freezing_a_scope_while_a_run_runs_is_busy_alike() {
    compare(
        hello(),
        true,
        vec![
            tweaked(send("r1", "first"), from_core),
            tweaked(send("r2", "scoped"), scoped_by_core),
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A scoped send that declares tools is refused, since tools on a scoped session come only from
/// a plan, alike.
#[tokio::test]
async fn a_scoped_send_declaring_tools_is_refused_alike() {
    compare(
        hello(),
        false,
        vec![tweaked(send("r1", "first"), scoped_with_tools)],
    )
    .await;
}

/// A send queued behind a scoped run drains into a run that carries the session's scope, alike.
#[tokio::test]
async fn a_queued_send_carries_the_frozen_scope_alike() {
    compare(
        hello(),
        true,
        vec![
            tweaked(send("r1", "first"), scoped_by_core),
            tweaked(send("r2", "queued"), scoped_by_core),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// An interrupting send on an idle session just starts its message, on both actors alike.
#[tokio::test]
async fn an_interrupt_on_an_idle_session_starts_alike() {
    compare(
        hello(),
        false,
        vec![
            send("r1", "first"),
            Step::Idle,
            interrupting(send("r2", "interrupting")),
            Step::Idle,
        ],
    )
    .await;
}

#[tokio::test]
async fn a_sessions_label_freezes_at_its_first_send_alike() {
    compare(
        hello(),
        false,
        vec![
            labelled(send("r1", "first"), "sidekick"),
            Step::Idle,
            // A later send repeating the label runs; one naming another is refused.
            labelled(send("r2", "second"), "sidekick"),
            Step::Idle,
            labelled(send("r3", "third"), "mason"),
            Step::Idle,
        ],
    )
    .await;
}

#[tokio::test]
async fn a_later_send_without_its_label_keeps_the_sessions_alike() {
    compare(
        hello(),
        false,
        vec![
            labelled(send("r1", "first"), "sidekick"),
            Step::Idle,
            send("r2", "second"),
            Step::Idle,
        ],
    )
    .await;
}

#[tokio::test]
async fn a_label_on_an_unlabelled_session_is_ignored_alike() {
    compare(
        hello(),
        false,
        vec![
            send("r1", "first"),
            Step::Idle,
            labelled(send("r2", "second"), "sidekick"),
            Step::Idle,
        ],
    )
    .await;
}

/// A `final_text` run must offer no tools, and the test request carries some.
fn final_text_with_tools(request: &mut SubmissionRequest) {
    request.structured_output = Some(
        serde_json::from_value(serde_json::json!({
            "mode": "final_text",
            "schema": {"type": "object"},
        }))
        .unwrap(),
    );
}

/// A `final_text` request offering no tools, which a fresh run would admit: a steer naming it
/// must still match what the running run froze.
fn final_text_untooled(request: &mut SubmissionRequest) {
    final_text_with_tools(request);
    request.tools = None;
    request.policy_allowed = Default::default();
}

#[tokio::test]
async fn a_final_text_send_offering_tools_is_refused_alike() {
    compare(
        hello(),
        false,
        vec![
            tweaked(send("r1", "first"), final_text_with_tools),
            send("r2", "second"),
            Step::Idle,
        ],
    )
    .await;
}

#[tokio::test]
async fn a_steer_naming_structured_output_the_run_did_not_freeze_is_refused_alike() {
    compare(
        hello(),
        true,
        vec![
            send("r1", "first"),
            steered(tweaked(send("r2", "second"), final_text_untooled)),
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// Four turns, each answering with text.
fn four_turns() -> Vec<Vec<NormalizedEvent>> {
    vec![
        super::tests::text_step("a1", "hello"),
        super::tests::text_step("a2", "again"),
        super::tests::text_step("a3", "more"),
        super::tests::text_step("a4", "done"),
    ]
}

/// Core under its own head scope, marking its message a notice.
fn noticed(request: &mut SubmissionRequest) {
    scoped_by_core(request);
    request.message_marks = [("notice".to_owned(), serde_json::json!(true))]
        .into_iter()
        .collect();
}

/// Core under its own head scope, saying its message speaks for the head's agent, which only
/// the scope's owner may say.
fn speaking_for(request: &mut SubmissionRequest) {
    scoped_by_core(request);
    request.message_marks = [(
        "speaks_for".to_owned(),
        serde_json::json!({"agent_id": "agent-1"}),
    )]
    .into_iter()
    .collect();
}

/// Another module under core's head scope, saying it speaks for the head's agent.
fn speaking_for_by_another(request: &mut SubmissionRequest) {
    speaking_for(request);
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "magic-context".into(),
    });
}

/// Core with no scope stamp, saying it speaks for an agent, which a send owning no scope can't.
fn speaking_for_unscoped(request: &mut SubmissionRequest) {
    speaking_for(request);
    request.scope = broca_protocol::SendScope::Unstamped;
}

/// Core under its own head scope, carrying both marks: an agent's automatic message, which a
/// runner declaring `notice_with_speaks_for` admits.
fn noticed_and_speaking_for(request: &mut SubmissionRequest) {
    speaking_for(request);
    request
        .message_marks
        .insert("notice".to_owned(), serde_json::json!(true));
}

/// [`noticed_and_speaking_for`], with the speaker's display name.
fn noticed_and_speaking_for_by_name(request: &mut SubmissionRequest) {
    noticed_and_speaking_for(request);
    request.message_marks.insert(
        "speaks_for".to_owned(),
        serde_json::json!({"agent_id": "agent-1", "name": "Ada"}),
    );
}

/// A send's display marks, a notice and the agent the scope's owner speaks for, are kept for a
/// run the send starts and for a run drained from the queue, and `session.read` serves them on
/// each run's message, alike.
#[tokio::test]
async fn a_sends_marks_are_kept_for_its_run_alike() {
    compare(
        four_turns(),
        true,
        vec![
            tweaked(send("r1", "first"), noticed),
            tweaked(send("r2", "queued"), speaking_for),
            Step::Release,
            Step::Release,
            Step::Idle,
            tweaked(send("r3", "third"), speaking_for),
            tweaked(send("r4", "queued too"), noticed),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A steer's display marks are kept with the steer, and `session.read` serves them on the
/// message the running run places, alike.
#[tokio::test]
async fn a_steers_marks_are_kept_alike() {
    compare(
        four_turns(),
        true,
        vec![
            tweaked(send("r1", "first"), scoped_by_core),
            tweaked(steered(send("s1", "steered")), noticed),
            Step::Release,
            Step::Release,
            Step::Idle,
            tweaked(send("r2", "second"), scoped_by_core),
            tweaked(steered(send("s2", "steered again")), speaking_for),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// Marks a send may not carry are refused naming the member, before the send's owner is
/// checked, alike: another module speaking for the scope owner's agent, and a send with no
/// scope speaking for one. A send whose marks are admitted then runs.
#[tokio::test]
async fn marks_a_send_may_not_carry_are_refused_alike() {
    compare(
        hello(),
        false,
        vec![
            tweaked(send("r1", "another's"), speaking_for_by_another),
            tweaked(send("r2", "unscoped"), speaking_for_unscoped),
            tweaked(send("r4", "first"), noticed),
            Step::Idle,
        ],
    )
    .await;
}

/// An agent's automatic message, a notice speaking for the head's agent, is kept with both
/// marks and the speaker's display name for a send that starts a run, a queued send and a
/// steer, and `session.read` serves them, alike.
#[tokio::test]
async fn an_agents_named_notice_is_kept_alike() {
    compare(
        four_turns(),
        true,
        vec![
            tweaked(send("r1", "first"), noticed_and_speaking_for_by_name),
            tweaked(
                steered(send("s1", "steered")),
                noticed_and_speaking_for_by_name,
            ),
            Step::Release,
            Step::Release,
            Step::Idle,
            tweaked(send("r2", "second"), noticed_and_speaking_for),
            tweaked(send("r3", "queued"), noticed_and_speaking_for_by_name),
            Step::Release,
            Step::Release,
            Step::Idle,
        ],
    )
    .await;
}

/// A module over a scratch folder whose opener can serve the session store, with the registry's
/// new-session switch `on` or off.
struct Module {
    dir: std::path::PathBuf,
    registry: LineageRegistry,
    key: BindIdentity,
    /// The caller whose sends reach the module's session.
    caller: super::tests::Caller,
}

impl Drop for Module {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(super) const IDLE: Duration = Duration::from_millis(100);

async fn module(steps: Vec<Vec<NormalizedEvent>>) -> Module {
    module_step_events(steps, None, None).await
}

#[tokio::test]
async fn cut_inspection_names_the_running_run_not_the_queued_send() {
    let gate = Arc::new(Notify::new());
    let store = module_options(
        vec![
            text_step("a1", "first answer"),
            text_step("a2", "second answer"),
        ],
        None,
        None,
        IDLE,
        Some(Arc::clone(&gate)),
    )
    .await;
    let sent = store.send("running-run", "first", None).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    let sent = store.send("queued-run", "second", None).await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");

    let lock = store
        .registry
        .lock_move_sessions(std::slice::from_ref(&store.key), false)
        .await
        .unwrap();
    assert_eq!(lock.busy[0].1.as_deref(), Some("run_active"));
    assert_eq!(
        lock.busy_run_ids.get(&store.key),
        Some(&RunId("running-run".into()))
    );
    drop(lock);
    head::run_out(&store, &Some(gate)).await;
}

async fn module_step_events(
    steps: Vec<Vec<NormalizedEvent>>,
    cipher: Option<broca_session_store::keys::Cipher>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
) -> Module {
    module_options(steps, cipher, step_events, IDLE, None).await
}

async fn module_options(
    steps: Vec<Vec<NormalizedEvent>>,
    cipher: Option<broca_session_store::keys::Cipher>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
    idle_ttl: Duration,
    gate: Option<Arc<Notify>>,
) -> Module {
    module_options_with_render(steps, cipher, step_events, idle_ttl, gate, None).await
}

async fn module_options_with_render(
    steps: Vec<Vec<NormalizedEvent>>,
    cipher: Option<broca_session_store::keys::Cipher>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
    idle_ttl: Duration,
    gate: Option<Arc<Notify>>,
    render_config: Option<serde_json::Value>,
) -> Module {
    let mut store_loop = executor(steps, gate);
    store_loop.provider.render_config = render_config;
    module_over(store_loop, cipher, step_events, idle_ttl).await
}

/// A module whose sessions run on `store_loop`.
async fn module_over(
    store_loop: super::tests::LoopExecutor,
    cipher: Option<broca_session_store::keys::Cipher>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
    idle_ttl: Duration,
) -> Module {
    module_over_with(store_loop, cipher, step_events, idle_ttl, |runtime| runtime).await
}

async fn module_over_with(
    store_loop: super::tests::LoopExecutor,
    cipher: Option<broca_session_store::keys::Cipher>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
    idle_ttl: Duration,
    configure: impl FnOnce(crate::store_open::StoreRuntime) -> crate::store_open::StoreRuntime,
) -> Module {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-open-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    // The session log's folder sits in the state root `dir`, beside the session store.
    let executor: Arc<dyn RunExecutor> = Arc::new(store_loop);
    let runtime = crate::store_open::StoreRuntime::open(
        &dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32])
            .creating(cipher.unwrap_or(broca_session_store::keys::Cipher::XChaCha20Poly1305)),
        Arc::clone(&executor),
        idle_ttl,
    )
    .await
    .unwrap();
    let mut opener = crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(dir.join("leases"))),
        executor,
        std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(configure(
            runtime,
        )))),
    )
    .with_idle_ttl(idle_ttl)
    .with_backup_classes(vec!["head".into()]);
    if let Some(events) = step_events {
        opener = opener.with_step_events(events);
    }
    let registry = LineageRegistry::new(Arc::new(opener));
    let key = BindIdentity::new(dir.join("project"), "store-actor", "s1");
    Module {
        dir,
        registry,
        key,
        caller: Default::default(),
    }
}

impl Module {
    async fn send(&self, run_id: &str, text: &str, conversation_key: Option<&str>) -> SendOutcome {
        self.send_request(run_id, request(text), conversation_key)
            .await
    }

    async fn send_request(
        &self,
        run_id: &str,
        request: SubmissionRequest,
        conversation_key: Option<&str>,
    ) -> SendOutcome {
        self.registry
            .route_submission(
                &self.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: conversation_key.map(str::to_owned),
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(self.caller.shape(run_id, &SendKey::Minted, request)),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .expect("the session opens")
    }

    /// Waits until the session is idle, then until its actor has closed and left the registry.
    async fn closed(&self) {
        broca_test_support::wait_until("the session's actor closes", || async {
            match self.registry.slot_state(&self.key) {
                None => Ok(()),
                Some(state) => Err(format!("{state:?}")),
            }
        })
        .await
    }

    fn head(&self) -> std::path::PathBuf {
        // A session created without a class is ordinary.
        broca_records::session_storage::session_storage_head(
            &self.dir,
            broca_records::session_storage::StorageClass::Ordinary,
            &broca_core::session_addr(&self.key),
        )
    }

    fn floor(&self) -> String {
        std::fs::read_to_string(self.dir.join(broca_records::floor::FEATURE_FLOOR_FILENAME))
            .unwrap_or_default()
    }

    /// The id each message of the store session stored when it was placed, in order.
    async fn stored_mids(&self) -> Vec<String> {
        let session = self.load().await;
        let placed = usize::try_from(session.conversation.placed).unwrap();
        session
            .entries(1, placed)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| {
                entry
                    .state
                    .facts
                    .expect("every message has facts")
                    .mid
                    .clone()
            })
            .collect()
    }

    async fn load(&self) -> Session<broca_session_store::backend::LocalBackend> {
        let backend = broca_session_store::backend::LocalBackend::for_state_root(
            self.dir.join(broca_records::SESSION_STORAGE_DIR),
            &self.dir,
        );
        let triple = broca_session_store::head::SessionTriple {
            project_root: self.key.project_root.display().to_string(),
            harness: self.key.harness.clone(),
            session: self.key.session.clone(),
        };
        Session::load(
            backend,
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
            &triple,
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap()
    }

    /// The text of every message the store session holds, read once its actor is gone.
    async fn store_texts(&self) -> Vec<String> {
        let backend = broca_session_store::backend::LocalBackend::new(
            self.dir.join(broca_records::SESSION_STORAGE_DIR),
        );
        let triple = broca_session_store::head::SessionTriple {
            project_root: self.key.project_root.display().to_string(),
            harness: self.key.harness.clone(),
            session: self.key.session.clone(),
        };
        let session = Session::load(
            backend,
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
            &triple,
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap();
        session
            .conversation
            .held_messages()
            .unwrap()
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.to_string()),
                _ => None,
            })
            .collect()
    }
}

/// With the switch on, a session that exists nowhere starts in the session store: its head is
/// written, no log is, and the feature floor names the session store before anything else. The
/// actor closes when idle, and the next send reopens the session from its head and runs after
/// the first run.
#[tokio::test]
async fn the_switch_starts_a_new_session_in_the_new_storage_and_reopens_it() {
    let module = module(vec![
        super::tests::text_step("a1", "hello"),
        super::tests::text_step("a2", "again"),
    ])
    .await;
    assert!(matches!(
        module.send("r1", "first", None).await,
        SendOutcome::Active { .. }
    ));
    module.closed().await;
    assert!(
        module.head().exists(),
        "the session's head is in the new storage"
    );
    assert!(
        module
            .floor()
            .contains(broca_records::floor::SESSION_STORAGE_FEATURE),
        "{}",
        module.floor()
    );
    assert!(matches!(
        module.send("r2", "second", None).await,
        SendOutcome::Active { .. }
    ));
    module.closed().await;
    assert_eq!(
        module.store_texts().await,
        ["first", "hello", "second", "again"]
    );
}

/// One `session.read` reply as JSON, with what a session keeps for itself taken out: the log
/// identity (`incarnation`), the history version, the subscribe cursor (`head`), each message's
/// id, and wall-clock times, which each run stamps for itself. A time is kept as whether it's
/// present.
async fn read_json(
    module: &Module,
    from_ordinal: Option<u64>,
    limit: Option<u64>,
    after_mid: Option<String>,
) -> (serde_json::Value, Vec<String>) {
    use crate::serve::{ServeHandler, SessionReadRequest};
    let mut request = SessionReadRequest::new(module.key.clone(), from_ordinal, limit);
    if after_mid.is_some() {
        request.history_version = Some(
            module
                .registry
                .read(SessionReadRequest::new(module.key.clone(), None, Some(1)))
                .await
                .expect("the session reads")
                .history_version,
        );
    }
    request.after_mid = after_mid;
    let reply = module
        .registry
        .read(request)
        .await
        .expect("the session reads");
    let mids = reply
        .messages
        .iter()
        .map(|message| message.mid.clone())
        .collect();
    let mut value = serde_json::to_value(&reply).unwrap();
    for member in ["incarnation", "history_version", "head"] {
        value.as_object_mut().unwrap().remove(member);
    }
    for message in value["messages"].as_array_mut().unwrap() {
        let message = message.as_object_mut().unwrap();
        message.remove("mid");
        for time in ["written_at", "created_at", "completed_at"] {
            if let Some(at) = message.get_mut(time) {
                *at = serde_json::json!(!at.is_null());
            }
        }
    }
    (value, mids)
}

/// A session in the session store reads its history: the newest page, a page from an ordinal, and
/// a page after a message's id, each pinned. The session's own message ids continue a read.
#[tokio::test]
async fn a_store_session_reads_as_the_same_history_on_todays_storage() {
    let store = module(vec![
        super::tests::text_step("a1", "hello"),
        super::tests::text_step("a2", "again"),
    ])
    .await;
    assert!(matches!(
        store.send("r1", "first", None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert!(matches!(
        store.send("r2", "second", None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert!(store.head().exists());
    for (from, limit) in [(None, None), (Some(1), Some(2)), (Some(3), Some(1))] {
        let (page, _) = read_json(&store, from, limit, None).await;
        broca_test_support::pin!(format!("page from {from:?} limit {limit:?}"), page);
    }
    let (_, store_mids) = read_json(&store, Some(1), Some(1), None).await;
    let (page, _) = read_json(&store, None, Some(2), Some(store_mids[0].clone())).await;
    broca_test_support::pin!("page after the first message", page);
    // The ids served are the ones the session stored when it placed each message.
    let (_, all) = read_json(&store, Some(1), None, None).await;
    assert_eq!(all, store.stored_mids().await);
    opted_reads(&store, "two finished runs").await;
    use cortexkit_role_llm_runner::read::MediaMode;
    for media in [
        MediaMode::Inline,
        MediaMode::Blocks,
        MediaMode::MediaRefs,
        MediaMode::Descriptors,
    ] {
        for opted in OPTED {
            for page in PAGES {
                let mut request = opted_request(&store.key, page, opted);
                request.media = media;
                let reply = store.registry.read(request).await.unwrap();
                let mut roles = Vec::new();
                for entry in &reply.messages {
                    let role = serde_json::to_value(entry.message.role).unwrap();
                    let wire = serde_json::to_string(entry).unwrap();
                    assert!(
                        wire.ends_with(&format!(",\"role\":{role}}}")),
                        "{media:?}, {opted:?}, {page:?}: role ends the read envelope: {wire}"
                    );
                    roles.push(role);
                }
                broca_test_support::pin!(format!("{media:?}, {opted:?}, {page:?}"), roles);
            }
        }
    }
    let request = serde_json::from_value(serde_json::json!({"form": "raw"})).unwrap();
    let reply = crate::history::read(&store.registry, &store.key, &request)
        .await
        .unwrap();
    let roles: Vec<_> = reply["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            assert_eq!(entry["role"], entry["message"]["role"]);
            assert!(entry["role"].is_string(), "raw envelope role: {entry}");
            (
                entry["role"].clone(),
                entry
                    .as_object()
                    .unwrap()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(roles.len(), 4);
    broca_test_support::pin!("raw history roles", roles);
    // A cursor naming another history version is refused, never answered.
    use crate::serve::{ServeHandler, SessionReadRequest};
    let mut stale = SessionReadRequest::new(store.key.clone(), None, Some(1));
    stale.after_mid = Some(store_mids[0].clone());
    stale.history_version = Some(7);
    assert!(matches!(
        store.registry.read(stale).await,
        Err(crate::serve::ServeError::HistoryChanged)
    ));
}

mod absent;
mod admission;
mod controls;
mod follows_folder;
mod head;
mod inherited_limit;
mod inline_refs;
mod keep_warm;
mod media;
mod media_ready;
mod media_render;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
mod model_choice;
mod one_shot;
mod ordered;
mod pauses;
mod photo_sends;
mod plan_notes;
mod plan_reads;
mod queued_model;
mod refresh;
mod restart_cut;
#[cfg(feature = "test-clock")]
mod retention;
mod scale_gate;
mod scopes;
mod sign_in_waits;
mod step_events;
mod streams;
mod unsaved;
mod warm;

pub(super) mod temperature;

#[cfg(feature = "test-clock")]
mod account_limit_pause;
mod held;

/// An unkeyed ordered send that waits behind a running run is answered with its submission id,
/// so the message its own run places keeps that id as its send id, on both storages. The new
/// storage writes it into the entry's facts, which reads serve as stored.
#[tokio::test]
async fn an_ordered_send_queued_behind_a_run_keeps_its_submission_id_on_both_storages() {
    use crate::serve::ServeHandler;

    {
        let gate = Arc::new(Notify::new());
        let mut steps = hello();
        steps.extend(hello());
        let module = module_options(steps, None, None, IDLE, Some(gate.clone())).await;
        let mut first = request("the running run");
        from_core(&mut first);
        let outcome = module.send_request("running", first, None).await;
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");

        let mut behind = request("ordered behind a run");
        from_core(&mut behind);
        behind.tools = None;
        behind.policy_allowed = Default::default();
        let outcome = module
            .registry
            .route_submission(
                &module.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("behind".into())),
                    request: Box::new(behind),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: Some(Box::new(
                        serde_json::from_value(serde_json::json!({"modes": ["idle_start"]}))
                            .unwrap(),
                    )),
                },
            )
            .await
            .unwrap();
        let SendOutcome::Pending { submission_id, .. } = outcome else {
            panic!("a send behind a running run waits: {outcome:?}")
        };
        broca_test_support::wait_until("both runs finish and the actor closes", || {
            gate.notify_one();
            let state = module.registry.slot_state(&module.key);
            async move {
                match state {
                    None => Ok(()),
                    Some(state) => Err(format!("{state:?}")),
                }
            }
        })
        .await;

        let read = module
            .registry
            .read(opted_request(
                &module.key,
                (Some(1), Some(100)),
                (true, false, false),
            ))
            .await
            .unwrap();
        let placed = read
            .messages
            .iter()
            .find(|entry| {
                entry.message.content.iter().any(|part| {
                    matches!(part, broca_protocol::ContentBlock::Text { text } if text == "ordered behind a run")
                })
            })
            .expect("the ordered send's run placed its message");
        assert_eq!(placed.send_id.as_deref(), Some(submission_id.0.as_str()));
        {
            let session = module.load().await;
            let stored = session.entries(1, 100).await.unwrap();
            let facts = stored
                .iter()
                .find(|entry| entry.ordinal == placed.ordinal)
                .and_then(|entry| entry.state.facts.as_ref())
                .unwrap();
            assert_eq!(facts.send_id.as_deref(), Some(submission_id.0.as_str()));
        }
        assert!(module.registry.stop_and_seal().await);
    }
}

/// Answered as waiting although no turn runs, here because the module is about to restart, a message
/// without an id of its own keeps the one that its sender was told.
#[tokio::test]
async fn an_unkeyed_send_held_by_a_restart_keeps_the_id_it_was_answered_with() {
    let module = module(hello()).await;
    let mut first = request("the turn before");
    from_core(&mut first);
    let outcome = module.send_request("before", first, None).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    module.closed().await;
    module.registry.begin_accepting_drain(u64::MAX);

    let mut held = request("held by the restart");
    from_core(&mut held);
    held.tools = None;
    held.policy_allowed = Default::default();
    let outcome = module
        .registry
        .route_submission(
            &module.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("held".into())),
                request: Box::new(held),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(serde_json::json!({"modes": ["idle_start"]})).unwrap(),
                )),
            },
        )
        .await
        .unwrap();
    let SendOutcome::Pending { submission_id, .. } = outcome else {
        panic!("a send that a restart holds waits: {outcome:?}")
    };
    assert!(module.registry.stop_and_seal().await);
    let session = module.load().await;
    let [waiting] = session.operations.queue.as_slice() else {
        panic!("one send waits: {:?}", session.operations.queue)
    };
    assert_eq!(waiting.send_id.as_ref(), Some(&submission_id.0));
}

#[tokio::test]
async fn unkeyed_direct_start_omits_send_id_on_both_storages() {
    use crate::serve::ServeHandler;

    let mut observed = Vec::new();
    {
        let module = module(hello()).await;
        let mut direct = request("unkeyed direct input");
        from_core(&mut direct);
        let outcome = module.send_request("unkeyed-direct", direct, None).await;
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        module.closed().await;

        let mut request = request("unkeyed ordered idle start");
        from_core(&mut request);
        request.tools = None;
        request.policy_allowed = Default::default();
        let outcome = module
            .registry
            .route_submission(
                &module.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("unkeyed-ordered".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: Some(Box::new(
                        serde_json::from_value(serde_json::json!({"modes": ["idle_start"]}))
                            .unwrap(),
                    )),
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        module.closed().await;

        let read = module
            .registry
            .read(opted_request(
                &module.key,
                (Some(1), Some(100)),
                (true, false, false),
            ))
            .await
            .unwrap();
        let history = crate::history::read(
            &module.registry,
            &module.key,
            &serde_json::from_value(serde_json::json!({"form": "raw"})).unwrap(),
        )
        .await
        .unwrap();
        let inputs: Vec<_> = read
            .messages
            .iter()
            .filter(|entry| entry.sender.is_some())
            .collect();
        assert_eq!(inputs.len(), 2);
        let raw: Vec<_> = history["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["sender"] == "prefrontal-core")
            .collect();
        assert_eq!(raw.len(), 2);
        for (input, raw) in inputs.into_iter().zip(raw) {
            assert_eq!(input.sender.as_deref(), Some("prefrontal-core"));
            observed.push((input.send_id.clone(), raw.get("send_id").cloned()));
        }
        assert!(module.registry.stop_and_seal().await);
    }
    assert_eq!(observed, vec![(None, None), (None, None)]);
}

#[tokio::test]
async fn send_ids_equal_the_admitted_keys_and_unkeyed_submission_on_both_storages() {
    for delivery in [
        broca_protocol::Delivery::Queue,
        broca_protocol::Delivery::Steer,
    ] {
        let gate = Arc::new(Notify::new());
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let executor = executor(hello(), Some(gate.clone()));
        let calls = executor.provider.inner.clone();
        let (commands, served, _) = super::tests::actor_with(executor, parts.clone()).await;
        let caller = super::tests::Caller::default();
        let second_key = if delivery == broca_protocol::Delivery::Queue {
            SendKey::Minted
        } else {
            SendKey::SendId("steer-key".into())
        };
        let mut second_id = "steer-key".to_owned();
        for (run, text, key, mode) in [
            (
                "native-first",
                "native keyed send",
                SendKey::SendId("start-key".into()),
                broca_protocol::Delivery::Queue,
            ),
            ("native-second", "native second send", second_key, delivery),
        ] {
            let mut request = caller.shape(run, &key, request(text));
            from_core(&mut request);
            let reply = super::tests::send_exactly(&commands, run, request, key, mode, None).await;
            broca_test_support::pin!("reply", reply);
            if run == "native-second" && delivery == broca_protocol::Delivery::Queue {
                let SendOutcome::Pending { submission_id, .. } = reply else {
                    panic!("queue returned {reply:?}")
                };
                second_id = submission_id.0;
            }
        }
        gate.notify_one();
        // Each scripted model call consumes one permit. Wait for the first permit to be
        // consumed before releasing the second, so Notify cannot coalesce the releases.
        broca_test_support::wait_until("the first call to consume its gate permit", || async {
            if !calls.calls().is_empty() {
                Ok(())
            } else {
                Err("the first model call is still gated".to_owned())
            }
        })
        .await;
        gate.notify_one();
        super::tests::idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let key = BindIdentity::new("/project", "store-actor", "s1");
        let request = opted_request(&key, (Some(1), Some(100)), (true, false, false));
        let read = crate::store_read::serve_view(&session, &parts, &request)
            .await
            .unwrap();
        for (text, id) in [
            ("native keyed send", "start-key"),
            ("native second send", second_id.as_str()),
        ] {
            let entry = read
                .messages
                .iter()
                .find(|entry| {
                    entry.message.content.iter().any(|part|
                matches!(part, broca_protocol::ContentBlock::Text {text: actual} if actual == text)
            )
                })
                .unwrap();
            assert_eq!(entry.sender.as_deref(), Some("prefrontal-core"));
            assert_eq!(entry.send_id.as_deref(), Some(id), "{text}");
        }
    }
}
