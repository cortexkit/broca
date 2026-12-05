//! The run loop and served operations share the same frozen configuration.

use super::{
    conditions::{self, SendContext},
    protocol::{
        notice::Conditions,
        read::Entry,
        rules::{ProviderRules, SignedParts},
        setup::ModelRef,
    },
};
use broca_records::{record::PlanManifest, record::RunConfig};
use cortexkit_compaction_view::rules::Floor;

/// What a send's compaction conditions and context read from its run's frozen configuration.
pub struct Frozen<'a> {
    pub model: &'a broca_protocol::request::ModelHandle,
    pub variant: Option<&'a str>,
    pub service_tier: Option<broca_protocol::request::ServiceTier>,
    pub frozen_render_config: &'a serde_json::Value,
    pub tools: &'a [broca_protocol::request::Tool],
    pub global_system: Option<&'a [broca_protocol::Message]>,
    pub auth_selection: Option<&'a broca_records::record::AuthSelection>,
    pub context_limit: Option<u64>,
    pub max_output_tokens: Option<u64>,
}

impl<'a> Frozen<'a> {
    pub fn of(config: &'a RunConfig) -> Self {
        Self {
            model: &config.model,
            variant: config.variant.as_deref(),
            service_tier: config.service_tier,
            frozen_render_config: &config.frozen_render_config,
            tools: &config.tools,
            global_system: config.global_system.as_deref().map(Vec::as_slice),
            auth_selection: config.auth_selection.as_ref(),
            context_limit: config.context_limit,
            max_output_tokens: config.generation.max_output_tokens,
        }
    }
}

fn model_ref(config: &Frozen<'_>) -> ModelRef {
    let mut model = ModelRef::new(&config.model.provider_module_id, &config.model.model_id);
    model.variant = config.variant.map(str::to_owned);
    model.service_tier = Some(
        config
            .service_tier
            .map_or_else(
                || broca_protocol::frozen_service_tier(config.frozen_render_config),
                |tier| tier.as_str(),
            )
            .to_owned(),
    );
    model
}

pub fn context_of(config: &Frozen<'_>, manifest: Option<&PlanManifest>) -> SendContext {
    let model = model_ref(config);
    let surface = serde_json::to_string(&serde_json::json!({
        "tools": config.tools,
        "system": manifest.map(|manifest| manifest.system_text.as_str()),
        "global_system": config.global_system,
    }))
    .expect("frozen configuration serializes");
    SendContext {
        model,
        account: config
            .auth_selection
            .and_then(crate::compaction::view::selection_account_label),
        surface,
        // What the request sends for an effort change is the renderer's to say; the run loop
        // fills these from the run's render config.
        thinking: None,
        effort_keeps_cache: false,
    }
}

/// The conditions a notice, ride or view check states. Entries retain billed usage; the
/// host-only fill overrides it only for the newest step that reported input usage.
/// `signed_floor` is the id of the entry the session's signed floor goes through ([`signed_floor`]).
pub fn conditions(
    config: &RunConfig,
    entries: &[Entry],
    chained: bool,
    newest_step_fill: Option<(&str, u64)>,
    signed_floor: Option<&str>,
) -> Result<Conditions, String> {
    // Conditions are not tied to the view the request was rendered under (`last_prompt_view` stays
    // absent).
    conditions_of(
        &Frozen::of(config),
        entries,
        chained,
        newest_step_fill,
        signed_floor,
        &|_| None,
        None,
    )
}

/// The session's signed floor, expressed as the stable ID of the last entry through which
/// requests drop signed reasoning. The caller resolves the entry whether it is in the window or
/// sealed. The Anthropic v4 renderer can name the run's first input for a cut at run start,
/// because that entry adds no signed reasoning.
///
/// `None` when there is no cutoff, or when `rules` say the model doesn't
/// bind signed parts to the request prefix (the floor then constrains nothing). An absent floor
/// keeps every view check as strict as it was before floors existed.
pub fn signed_floor(
    through: Option<&str>,
    rules: &ProviderRules,
) -> Option<cortexkit_role_compaction::SignedFloor> {
    if rules.signed_parts == SignedParts::None {
        return None;
    }
    through.map(cortexkit_role_compaction::SignedFloor::new)
}

/// The id of the entry with ordinal `floor` among `entries`, for a caller that holds every
/// entry its floor can name. `None` when `floor` is absent or zero, or `entries` don't hold it.
pub fn floor_entry(floor: Option<u64>, entries: &[Entry]) -> Option<&str> {
    let through = floor.filter(|floor| *floor > 0)?;
    entries
        .iter()
        .find(|entry| entry.ordinal == through)
        .map(|entry| entry.mid.as_str())
}

/// The floor the view checks honour under `conditions`: signed parts it covers are already
/// gone from every request, so a view that keeps them is never refused for them (compaction
/// contract W3.5), whether or not the provider was told of the floor.
pub fn view_floor(conditions: &Conditions) -> Floor<'_> {
    conditions
        .signed_floor
        .as_ref()
        .map_or(Floor::none(), |floor| Floor::through(&floor.through))
}

/// [`conditions`] from a run's frozen choices in any shape. `prompt_view` names, for the entry
/// whose usage gives the session's fill ([`last_prompt`]), the version of the view the request
/// that produced it was rendered under: `Some(0)` for no view, `None` when the caller can't tie
/// that request to a view. `statement_seq` is the newest log record the statement reflects;
/// rule-only checks may omit it. The runtime gates the stamp on the provider's declaration.
pub fn conditions_of(
    config: &Frozen<'_>,
    entries: &[Entry],
    chained: bool,
    newest_step_fill: Option<(&str, u64)>,
    signed_floor: Option<&str>,
    prompt_view: &dyn Fn(&Entry) -> Option<u64>,
    statement_seq: Option<u64>,
) -> Result<Conditions, String> {
    let window = config
        .context_limit
        .ok_or("compaction requires a frozen context_limit")?;
    // A run without a frozen `max_output_tokens` still reserves the model's output cap from
    // the frozen render config.
    let reserve = config
        .max_output_tokens
        .or_else(|| {
            config
                .frozen_render_config
                .pointer("/max_output_tokens")
                .and_then(serde_json::Value::as_u64)
        })
        .unwrap_or(0);
    if window > 9_007_199_254_740_991 || reserve > 9_007_199_254_740_991 {
        return Err(
            "compaction context_limit or output reserve exceeds the protocol integer range".into(),
        );
    }
    let mut conditions = conditions::conditions_with_fact(
        model_ref(config),
        window,
        reserve,
        chained,
        // Broca's own reasoning decision when the run froze the catalog's fact, never the raw
        // catalog value (see `conditions::reasoning_fact`).
        conditions::reasoning_fact(config.frozen_render_config),
    );
    if statement_seq.is_some_and(|seq| seq > 9_007_199_254_740_991) {
        return Err("compaction statement_seq exceeds the protocol integer range".into());
    }
    conditions.statement_seq = statement_seq;
    conditions.rules.media =
        broca_protocol::media_limits::from_frozen_config(config.frozen_render_config);
    conditions.accepts_images = config
        .frozen_render_config
        .pointer("/media/modalities/image")
        .and_then(serde_json::Value::as_bool);
    // The provider measures the session's fill from this field alone; without it a session
    // never reaches the provider's compaction threshold.
    // The view is read off the same entry as the reading, so the two always describe one
    // request: the provider ignores a reading taken under an older view than its newest.
    let reading = last_prompt(entries, newest_step_fill);
    conditions.last_prompt_tokens = reading.map(|(_, tokens)| tokens);
    conditions.last_prompt_view = reading.and_then(|(entry, _)| prompt_view(entry));
    // Every condition carries the floor; the runtime sends it only to a provider that declares
    // it reads one (`runtime::Runtime`).
    conditions.signed_floor = self::signed_floor(signed_floor, &conditions.rules);
    Ok(conditions)
}

/// The newest measured prompt size among `entries`, with the entry whose usage gave it.
pub fn last_prompt<'e>(
    entries: &'e [Entry],
    newest_step_fill: Option<(&str, u64)>,
) -> Option<(&'e Entry, u64)> {
    entries.iter().rev().find_map(|entry| {
        let prompt = entry.usage.as_ref()?.prompt_tokens?;
        Some((
            entry,
            match newest_step_fill {
                Some((mid, fill)) if entry.mid == mid => fill,
                _ => prompt,
            },
        ))
    })
}

/// The reference a request's prompt names a view's inserted image by. The prompt carries only
/// the reference; the image's bytes reach the render through [`inserted_media`].
pub fn image_reference(
    image: &super::protocol::view::InsertedImage,
) -> Result<broca_protocol::MediaRef, String> {
    decoded(image).map(|(reference, _)| reference)
}

/// The bytes of every image `view` inserts, by digest, for the requests it applies to
/// (`CallOptions::view_media`). Each was checked when the view was accepted
/// (`views::check_boundary`); one that no longer decodes is left out, and its reference then
/// renders as a marker.
pub fn inserted_media(view: &super::protocol::view::View) -> broca_protocol::request::ViewMedia {
    let mut media = broca_protocol::request::ViewMedia::default();
    for edit in &view.edits {
        let super::protocol::view::EditOp::Insert { message, .. } = &edit.op else {
            continue;
        };
        for image in &message.images {
            if let Ok((reference, bytes)) = decoded(image) {
                media.insert(reference.sha256, bytes.into());
            }
        }
    }
    media
}

fn decoded(
    image: &super::protocol::view::InsertedImage,
) -> Result<(broca_protocol::MediaRef, Vec<u8>), String> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&image.data)
        .map_err(|error| error.to_string())?;
    let reference = crate::media_validation::validate_media(&bytes, &image.media_type)
        .map_err(|reason| format!("compaction image refused: {reason:?}"))?;
    Ok((reference, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::request::{ModelHandle, ServiceTier, Tool};
    use serde_json::json;

    #[test]
    fn conditions_serialize_like_the_send_context_model_path() {
        let model = ModelHandle::new("chatgpt", "gpt-6.2");
        let render = json!({"service_tier": "ultrafast", "max_output_tokens": 8192});
        let tools = [Tool {
            name: "read".into(),
            description: "Read a file".into(),
            input_schema: json!({"type": "object", "properties": {"path": {"type": "string"}}})
                .into(),
            module: None,
            execution_mode: Default::default(),
            reply: None,
        }];

        for (tools, variant, service_tier, expected_tier) in [
            (
                tools.as_slice(),
                Some("high"),
                Some(ServiceTier::Priority),
                "priority",
            ),
            (&[][..], None, None, "ultrafast"),
        ] {
            let config = Frozen {
                model: &model,
                variant,
                service_tier,
                frozen_render_config: &render,
                tools,
                global_system: None,
                auth_selection: None,
                context_limit: Some(200_000),
                max_output_tokens: None,
            };
            let legacy_model = context_of(&config, None).model;
            assert_eq!(legacy_model.provider, "chatgpt");
            assert_eq!(legacy_model.model, "gpt-6.2");
            assert_eq!(legacy_model.variant.as_deref(), variant);
            assert_eq!(legacy_model.service_tier.as_deref(), Some(expected_tier));

            let expected =
                conditions::conditions_with_fact(legacy_model, 200_000, 8192, false, None);
            let actual = conditions_of(&config, &[], false, None, None, &|_| None, None).unwrap();
            assert_eq!(
                serde_json::to_vec(&actual).unwrap(),
                serde_json::to_vec(&expected).unwrap(),
                "variant {variant:?}, tier {service_tier:?}"
            );
        }
    }
}
