//! Compare the rendered history head of two requests without replaying either request in full.

use std::sync::Arc;

use broca_core::compaction_v2::{
    self as v2,
    protocol::view::{EditOp, InsertAt, View},
};
use broca_protocol::{CallOptions, ContentBlock, ModelHandle, Role};
use broca_provider::{
    spec::WireFamilyId,
    wire::{cache_lifetime, CacheLifetime, FrozenRenderConfig},
};
use broca_session_loop::Writer;
use broca_session_store::{
    backend::SessionBackend,
    fold::operations::CacheSend,
    record::{PartKind, Record},
    session::{RequestView, Session},
};
use serde_json::Value;

const HEAD_ENTRIES: usize = 8;

pub(super) fn report_reconcile(key: &broca_protocol::BindIdentity, generation: Option<u64>) {
    if let Some(generation) = generation {
        tracing::info!(
            session = %key.session,
            generation,
            "the run's first request rewrites from the first history message; the pending plan change applies with it"
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Difference {
    Unchanged,
    BeforeHistory,
    History(usize),
    Unknown,
}

/// Only wire rows count, not transcript ordinals, view ids, or the edits that produced them.
struct Rendering {
    leading: Vec<Value>,
    messages: Vec<Value>,
}

fn first_change(previous: &Rendering, candidate: &Rendering) -> Difference {
    if previous.messages.is_empty() || candidate.messages.is_empty() {
        return Difference::Unknown;
    }
    if previous.leading != candidate.leading {
        return Difference::BeforeHistory;
    }
    if let Some(at) = previous
        .messages
        .iter()
        .zip(&candidate.messages)
        .position(|(a, b)| a != b)
    {
        return Difference::History(at);
    }
    Difference::Unchanged
}

impl<B: SessionBackend + Send + Sync + 'static> super::StoreActor<B> {
    pub(super) async fn reported_cache_lapsed(
        &self,
        send: Option<&CacheSend>,
        model: &ModelHandle,
        now_ms: u64,
    ) -> bool {
        let Some(send) = send else {
            return false;
        };
        let lifetime = async {
            let start = self.session.find_run_start(&send.run_id).await.ok()??;
            if &start.model != model {
                return None;
            }
            let part = start
                .setup
                .iter()
                .find(|part| part.kind == PartKind::RenderConfig)?;
            let blob = broca_session_loop::parts::shared(&self.parts, part).ok()?;
            let render = start.render_config(blob).ok()?;
            let frozen: FrozenRenderConfig =
                serde_json::from_value(Arc::unwrap_or_clone(render)).ok()?;
            // A model request or a cache-warming send can refresh the timestamp. The stored
            // fact identifies its run but not which route reached the cache. If that run could
            // use a refusal fallback, the primary route's reported lifetime is not enough.
            if frozen.refusal_fallback.is_some() {
                return None;
            }
            cache_lifetime(
                frozen.cache.as_ref(),
                frozen.family_id,
                &start.model.provider_module_id,
            )
        }
        .await;
        matches!(lifetime, Some(CacheLifetime::Explicit(ttl)) if now_ms.saturating_sub(send.sent_at_ms) > ttl)
    }

    pub(super) async fn rewrites_first_history(
        &self,
        admission: Option<&broca_session_loop::run::Admission>,
    ) -> bool {
        let operations = self.session.operations();
        let window_start = self.session.conversation().window_start();
        if operations.view_accepted.is_none() && window_start <= 1 {
            return false;
        }
        match Box::pin(self.history_difference(admission, window_start)).await {
            Ok(Difference::BeforeHistory | Difference::History(0)) => true,
            Ok(Difference::History(_) | Difference::Unchanged) => false,
            Ok(Difference::Unknown) => {
                tracing::debug!(session = %self.key.session, "the first history message could not be compared");
                false
            }
            Err(error) => {
                tracing::debug!(session = %self.key.session, %error, "the first history message could not be compared");
                false
            }
        }
    }

    async fn history_difference(
        &self,
        admission: Option<&broca_session_loop::run::Admission>,
        window_start: u64,
    ) -> Result<Difference, String> {
        let operations = self.session.operations();
        let previous = self
            .session
            .last_request_history()
            .ok_or("the last send is not in the open log")?;
        if previous.history_version != operations.history_version {
            return Err("the previous request was on a different transcript branch".into());
        }
        let applied = operations
            .view_applied
            .as_ref()
            .map(|view| view.view.version);
        let accepted = operations.view_accepted.as_ref().map(|view| view.version);
        let (applied_record, accepted_record) = self.session.request_view_records();
        let (version, record) = if accepted != applied {
            // A new view checked against unchanged history can be selected before the new
            // user input is placed. A view the last request did not take, or one checked before
            // a tool call completed, cannot stand in for the next boundary's validation.
            if accepted_record.is_none_or(|record| record.seq.get() <= previous.attempt_seq)
                || !self.session.request_view_still_matches_transcript()
                || (previous.view_version.is_some()
                    && operations.plan.as_ref().is_some_and(|plan| {
                        plan.notes.iter().any(|delivery| {
                            delivery.blocks == Some(true) && !delivery.notes.is_empty()
                        })
                    }))
            {
                return Err("the accepted view has not passed the next request boundary".into());
            }
            (accepted, accepted_record)
        } else {
            (applied, applied_record)
        };
        if previous.view_version == version && previous.window_start == window_start {
            return Ok(Difference::Unchanged);
        }
        let admission = admission.ok_or("the session has no previous render route")?;
        let Some(Record::Attempt(attempt)) = self
            .session
            .ledger_record(previous.attempt_seq)
            .await
            .map_err(|error| format!("{error:?}"))?
        else {
            return Err("the previous attempt is unavailable".into());
        };
        if attempt.run_id != admission.run_id {
            return Err("the latest run did not send the previous request".into());
        }
        let frozen: FrozenRenderConfig =
            serde_json::from_value(admission.render_config.as_ref().clone())
                .map_err(|error| error.to_string())?;
        if attempt
            .telemetry
            .as_ref()
            .is_some_and(|telemetry| telemetry.parse().get("routed_model").is_some())
        {
            return Err("the previous request used a refusal fallback route".into());
        }
        let (old_view, next_view) = {
            let state = self.compaction_session.state.lock().await;
            let held = |version| {
                [state.applied_received(), state.latest_received()]
                    .into_iter()
                    .flatten()
                    .find(|received| Some(received.view().version) == version)
                    .map(|received| Arc::new(received.view().clone()))
            };
            (held(previous.view_version), held(version))
        };
        let old_view = match old_view {
            Some(view) => Some(view),
            None => read_view(&self.session, previous.view_version, previous.view).await?,
        };
        let next_view = match next_view {
            Some(view) => Some(view),
            None => read_view(&self.session, version, record).await?,
        };
        let old = Box::pin(render(
            &self.session,
            admission,
            &frozen,
            Window {
                start: previous.window_start,
                through: previous.through,
                view: old_view.as_deref(),
                extends: false,
            },
        ))
        .await?;
        let next = Box::pin(render(
            &self.session,
            admission,
            &frozen,
            Window {
                start: window_start,
                through: self.session.conversation().placed,
                view: next_view.as_deref(),
                extends: true,
            },
        ))
        .await?;
        Ok(first_change(&old, &next))
    }
}

async fn read_view<B: SessionBackend>(
    session: &Session<B>,
    version: Option<u64>,
    record: Option<RequestView>,
) -> Result<Option<Arc<View>>, String> {
    let Some(version) = version else {
        return Ok(None);
    };
    let record = record.ok_or("the request's view record is not indexed")?;
    let Some(Record::View(view)) = session
        .ledger_record(record.seq.get())
        .await
        .map_err(|e| format!("{e:?}"))?
    else {
        return Err("the request's view record is missing".into());
    };
    if view.version != version {
        return Err("the request's view record names a different version".into());
    }
    let mut state = v2::state::State::default();
    let edits =
        serde_json::from_value::<Vec<broca_records::record::StoredViewEdit>>(view.edits.parse())
            .map_err(|error| error.to_string())?;
    if edits
        .iter()
        .any(|edit| matches!(edit, broca_records::record::StoredViewEdit::Previous { .. }))
    {
        let previous = record.previous.ok_or("the view's base is not indexed")?;
        let Some(Record::View(base)) = session
            .ledger_record(previous.get())
            .await
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("the view's base is missing".into());
        };
        let edits = serde_json::from_value::<Vec<broca_records::record::StoredViewEdit>>(
            base.edits.parse(),
        )
        .map_err(|error| error.to_string())?;
        v2::fold::restore_view(
            &mut state,
            base.version,
            base.checksum,
            &edits,
            base.built_through,
            base.new_signed,
            base.applied_by,
        )?;
    }
    v2::fold::restore_view(
        &mut state,
        view.version,
        view.checksum,
        &edits,
        view.built_through,
        view.new_signed,
        view.applied_by,
    )?;
    Ok(state
        .latest_received()
        .map(|received| Arc::new(received.view().clone())))
}

/// A cut can jump straight to its first surviving entry. Reads are bounded independently of
/// the window's size; lookahead lets the wire renderer merge adjacent turns before comparison.
struct Window<'a> {
    start: u64,
    through: u64,
    view: Option<&'a View>,
    extends: bool,
}

async fn render<B: SessionBackend>(
    session: &Session<B>,
    admission: &broca_session_loop::run::Admission,
    frozen: &FrozenRenderConfig,
    window: Window<'_>,
) -> Result<Rendering, String> {
    let Window {
        mut start,
        through,
        view,
        extends,
    } = window;
    let edits = view.map_or(&[][..], |view| &view.edits);
    let mut named = Vec::new();
    if let Some(mid) = view.and_then(v2::views::cut_through) {
        let entry = session
            .entry_by_mid(mid)
            .await
            .map_err(|e| format!("{e:?}"))?
            .filter(|entry| entry.ordinal <= through)
            .ok_or("the view's cut is outside the request history")?;
        start = start.max(entry.ordinal + 1);
        named.push(entry);
    } else if start > 1 && view.is_some() {
        return Err("a view without a cut can restore sealed entries ahead of the window".into());
    }
    for edit in edits {
        if let EditOp::Insert {
            at: InsertAt::Before(mid),
            ..
        } = &edit.op
        {
            let entry = session
                .entry_by_mid(mid)
                .await
                .map_err(|e| format!("{e:?}"))?
                .ok_or("an insertion anchor is missing")?;
            if entry.ordinal < start && entry.ordinal <= through {
                named.push(entry);
            }
        }
    }
    let count = through
        .saturating_add(1)
        .saturating_sub(start)
        .min(HEAD_ENTRIES as u64) as usize;
    let mut stored = session
        .compaction_entries(start, count)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let sampled_through = stored
        .last()
        .map_or(start.saturating_sub(1), |entry| entry.ordinal);
    named.append(&mut stored);
    // The shared render planner protects the final turn. A truncated head is not that turn,
    // so include the real last entry for planning without keeping its output in the preview.
    if sampled_through < through {
        named.extend(
            session
                .compaction_entries(through, 1)
                .await
                .map_err(|e| format!("{e:?}"))?,
        );
    }
    named.sort_unstable_by_key(|entry| entry.ordinal);
    named.dedup_by_key(|entry| entry.ordinal);
    let entries = named
        .iter()
        .map(broca_session_loop::entries::project)
        .collect::<Result<Vec<_>, _>>()?;
    let stored: Vec<_> = named
        .into_iter()
        .map(|entry| entry.message.as_ref().clone())
        .collect();
    let prompt = v2::render::prompt_with_rides(
        &stored,
        &entries,
        &Default::default(),
        edits,
        v2::host::image_reference,
    )?;
    let mut incomplete = sampled_through < through || extends;
    let mut head = Vec::new();
    for mut message in prompt {
        if message
            .ordinal
            .is_some_and(|ordinal| ordinal >= sampled_through)
        {
            incomplete = true;
            break;
        }
        if !matches!(message.role, Role::User | Role::Assistant | Role::System)
            || !message
                .content
                .iter()
                .all(|block| matches!(block, ContentBlock::Text { .. }))
        {
            incomplete = true;
            // A reply with visible text still ends the preceding user row even if we cannot
            // reconstruct its reasoning. Use its text only as lookahead and discard its row.
            if message.role == Role::Assistant {
                message.content.retain(
                    |block| matches!(block, ContentBlock::Text { text } if !text.is_empty()),
                );
                if !message.content.is_empty() {
                    head.push(message);
                }
            }
            break;
        }
        head.push(message);
    }
    let wire =
        broca_provider::registry::wire_family(frozen.family_id).ok_or("unknown wire family")?;
    let mut opts = v2::systems::view(CallOptions::new(head), &admission.global_system)?;
    opts.tools = admission.tools.clone();
    opts.target_model = Some(admission.model.clone());
    let mut shape = wire.shape(frozen, &opts);
    let (main, rows) = match frozen.family_id {
        WireFamilyId::AnthropicMessages => ("system", "messages"),
        WireFamilyId::BedrockConverse => ("system", "messages"),
        WireFamilyId::OpenAiChat => ("", "messages"),
        WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt => {
            ("instructions", "input")
        }
        WireFamilyId::Gemini => ("systemInstruction", "contents"),
        WireFamilyId::GoogleCodeAssist => {
            shape = shape["request"].take();
            ("systemInstruction", "contents")
        }
    };
    strip_cache_markers(&mut shape[rows]);
    if !main.is_empty() {
        strip_cache_markers(&mut shape[main]);
    }
    let mut leading = vec![shape[main].take()];
    let messages = shape[rows]
        .as_array_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    let first = messages
        .iter()
        .position(|row| !matches!(row["role"].as_str(), Some("system" | "developer")))
        .unwrap_or(messages.len());
    let mut messages = messages.into_iter();
    leading.extend(messages.by_ref().take(first));
    let mut messages: Vec<_> = messages.collect();
    if incomplete {
        // The last wire row may merge with the part of the window we did not read.
        messages.pop();
    }
    Ok(Rendering { leading, messages })
}

fn strip_cache_markers(value: &mut Value) {
    match value {
        Value::Array(values) => {
            values.retain(|value| value.get("cachePoint").is_none());
            for value in values {
                strip_cache_markers(value);
            }
        }
        Value::Object(object) => {
            object.remove("cache_control");
            for value in object.values_mut() {
                strip_cache_markers(value);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_the_wire_message_position_of_the_first_difference() {
        let render = |system: &str, history: &[&str]| Rendering {
            leading: vec![system.into()],
            messages: history.iter().map(|message| (*message).into()).collect(),
        };
        let old = render("system", &["first", "second"]);
        for (next, expected) in [
            (
                render("changed", &["first", "second"]),
                Difference::BeforeHistory,
            ),
            (
                render("system", &["changed", "second"]),
                Difference::History(0),
            ),
            (
                render("system", &["first", "changed"]),
                Difference::History(1),
            ),
            (
                render("system", &["first", "second", "new"]),
                Difference::Unchanged,
            ),
            (render("system", &[]), Difference::Unknown),
        ] {
            assert_eq!(first_change(&old, &next), expected);
        }
    }
}
