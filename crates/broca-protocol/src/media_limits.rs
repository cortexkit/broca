//! Serving-model limits shared by the compaction lane and the request renderer.

use serde::Deserialize;

pub use cortexkit_role_compaction::media::{
    MediaCount, MediaKind, MediaLimit, MediaLimits, MediaLongEdge, MediaOver,
};

/// A request's fit mode; never serialized into a prompt or a log record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Fit {
    #[default]
    Legacy,
    /// Ask the compaction provider before fitting any stated limits.
    Check,
    /// Fit locally once compaction has answered or the step's view is frozen.
    LastResort,
    /// One resend after the model provider refused the request's media.
    Retry {
        refusal: std::sync::Arc<MediaRefusal>,
    },
}

impl Fit {
    pub fn managed(&self) -> bool {
        !matches!(self, Self::Legacy)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MediaRefusal {
    pub limits: Vec<MediaOver>,
    /// The provider's own error code for the media refusal (for example
    /// `max_images_per_request`). It's kept off the provider error and published only on the
    /// run's terminal error.
    pub provider_detail_code: Option<String>,
    /// The media kinds the model provider counted, if the refusal identified them.
    pub counted_kinds: Option<Vec<MediaKind>>,
    pub request_sha256: Option<String>,
    /// Length of the refused physical body, in the same byte domain as its digest.
    pub request_body_len: Option<u64>,
    pub view_applied: bool,
}

/// A stored run error's caller-facing media detail. Other error kinds retain their own rules.
pub fn terminal_detail(error: &serde_json::Value) -> Option<Box<serde_json::Value>> {
    use cortexkit_role_llm_runner::{errors::provider_codes, run::RunError};
    (error.get("provider_code")?.as_str()? == provider_codes::MEDIA_LIMIT_EXCEEDED).then_some(())?;
    let error = RunError::deserialize(error).ok()?;
    serde_json::to_value(error.media_limit_detail()?)
        .ok()
        .map(Box::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_media_detail_is_typed_without_closing_other_run_error_detail() {
        use cortexkit_role_llm_runner::run::{RunError, RunStatus};
        use serde_json::json;

        let other = json!({"class":"permanent","message":"no capacity","provider_code":"concurrency_full","detail":{"routing_detail":{"reason":"capacity"}}});
        let role_error = RunError::deserialize(&other).unwrap();
        assert!(role_error.media_limit_detail().is_none());
        assert_eq!(serde_json::to_value(role_error).unwrap(), other);
        let status = json!({"state":"error","error":other});
        let status = RunStatus::deserialize(&status).unwrap();
        assert_eq!(serde_json::to_value(status).unwrap()["error"], other);
        assert_eq!(terminal_detail(&other), None);

        let mut media = other;
        media["provider_code"] = json!("media_limit_exceeded");
        assert_eq!(terminal_detail(&media), None);
        media["detail"] = json!({"limit":"count"});
        assert_eq!(
            terminal_detail(&media),
            Some(Box::new(json!({"limit":"count"})))
        );
    }
}

/// Measurements over media the model accepts and the route can place in the request.
#[derive(Default)]
pub struct Usage {
    pub images: u64,
    pub documents: u64,
    pub long_edge: u64,
    pub bytes: Option<u64>,
}

impl Usage {
    pub fn of<'a>(
        media: impl IntoIterator<Item = &'a crate::MediaRef>,
        bytes: Option<u64>,
    ) -> Self {
        let mut usage = Self {
            bytes,
            ..Self::default()
        };
        for item in media {
            match item.kind {
                crate::MediaKind::Image => {
                    usage.images += 1;
                    usage.long_edge = usage.long_edge.max(u64::from(
                        item.width.unwrap_or(0).max(item.height.unwrap_or(0)),
                    ));
                }
                crate::MediaKind::Document => usage.documents += 1,
                _ => {}
            }
        }
        usage
    }

    pub fn actual(&self, limit: MediaLimit, limits: &MediaLimits) -> Option<u64> {
        match limit {
            MediaLimit::Count => Some(
                self.count(
                    limits
                        .count
                        .as_ref()
                        .and_then(|count| count.kinds.as_deref()),
                ),
            ),
            MediaLimit::LongEdgeAbove => Some(self.long_edge),
            MediaLimit::RequestBytes => self.bytes,
            _ => None,
        }
    }

    pub fn count(&self, kinds: Option<&[MediaKind]>) -> u64 {
        match kinds {
            None => self.images + self.documents,
            Some(kinds) => {
                u64::from(kinds.contains(&MediaKind::Image)) * self.images
                    + u64::from(kinds.contains(&MediaKind::Document)) * self.documents
            }
        }
    }

    pub fn exceeded(&self, limits: &MediaLimits) -> Vec<MediaOver> {
        let edge = limits
            .long_edge_above
            .iter()
            .flatten()
            .filter(|rule| self.images + self.documents > rule.above)
            .map(|rule| rule.px)
            .min();
        [
            (
                MediaLimit::Count,
                limits.count.as_ref().map(|count| count.max),
            ),
            (MediaLimit::LongEdgeAbove, edge),
            (MediaLimit::RequestBytes, limits.request_bytes),
        ]
        .into_iter()
        .filter_map(|(limit, value)| {
            let (value, actual) = value.zip(self.actual(limit, limits))?;
            (actual > value).then(|| MediaOver::new(limit, Some(value), Some(actual)))
        })
        .collect()
    }
}

/// Project the runner's legacy profile policy onto the compaction vocabulary.
pub fn from_policy(
    image_count: Option<u64>,
    conditional_sides: impl IntoIterator<Item = (u64, u64)>,
    bytes: Option<u64>,
) -> MediaLimits {
    let mut limits = MediaLimits::new();
    limits.count = image_count.map(|max| MediaCount::new(max, Some(vec![MediaKind::Image])));
    // Above zero is a per-item bound. Keep it in the renderer, not in the view planner.
    let mut sides = std::collections::BTreeMap::new();
    for (above, px) in conditional_sides
        .into_iter()
        .filter(|(above, _)| *above > 0)
    {
        sides
            .entry(above)
            .and_modify(|previous: &mut u64| *previous = (*previous).min(px))
            .or_insert(px);
    }
    if !sides.is_empty() {
        limits.long_edge_above = Some(
            sides
                .into_iter()
                .map(|(above, px)| MediaLongEdge::new(above, px))
                .collect(),
        );
    }
    limits.request_bytes = bytes;
    limits
}

/// Read the serving model's limits without reading or resolving the catalog again. Older frozen
/// profiles stored only the runner's policy fields; project those directly on replay.
pub fn from_frozen_config(config: &serde_json::Value) -> Option<MediaLimits> {
    let profile = config.get("media")?.as_object()?;
    if let Some(compaction) = profile.get("compaction_limits") {
        let limits: MediaLimits = serde_json::from_value(compaction.clone()).ok()?;
        if limits != MediaLimits::default() {
            return Some(limits);
        }
        // An empty override records that the run negotiated media limits, not that the
        // model has none. Read its limits from the frozen runner policy below.
    }
    let sides = profile
        .get("dimension_limits")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|side| {
            Some((
                side.get("above_count")?.as_u64()?,
                side.get("max_side_px")?.as_u64()?,
            ))
        });
    Some(from_policy(
        profile
            .get("image")
            .and_then(|image| image.get("max_count"))
            .and_then(serde_json::Value::as_u64),
        sides,
        profile
            .get("request_cap_bytes")
            .and_then(serde_json::Value::as_u64),
    ))
}
