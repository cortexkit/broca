//! The service level a `route.account_for` answer may carry.
//!
//! The level decides what a run costs, so an answer that breaks these rules is final: the send is
//! refused before any provider call, and the session's previous account is not reused. That sets
//! it apart from an outage, where routing gave no answer at all.

use serde_json::Value;

/// Why an admission is refused over its service level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TierRefusal {
    /// The run names a level, and routing declares no `service_tier`, so it can't approve one.
    Unsupported { asked: String },
    /// Routing answered a level the request does not allow.
    Answer {
        asked: Option<String>,
        chosen: Option<String>,
    },
}

impl TierRefusal {
    /// A fixed name for logs and counters.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unsupported { .. } => "service_tier_unsupported",
            Self::Answer { .. } => "service_tier_mismatch",
        }
    }
}

impl std::fmt::Display for TierRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported { asked } => write!(
                f,
                "Routing does not support service tiers, so it can't approve the requested \
                 {asked:?} tier."
            ),
            Self::Answer { asked, chosen } => {
                match chosen {
                    Some(chosen) => write!(f, "Routing answered the {chosen:?} service tier")?,
                    None => write!(f, "Routing did not answer a service tier")?,
                }
                match asked {
                    Some(asked) => write!(f, " to a request for {asked:?}."),
                    None => write!(f, " to a request that named none."),
                }
            }
        }
    }
}

impl std::error::Error for TierRefusal {}

/// The level `params` names, if any.
pub(super) fn asked(params: &Value) -> Option<&str> {
    params.get("service_tier").and_then(Value::as_str)
}

/// Whether routing may answer `chosen` to the request `params`.
///
/// A request that names no level stays at Standard. One that also carries a decision id gets
/// exactly the level it names, because the decision already fixed it. Any other request gets its
/// own level, or for the speeds a slower one.
pub(super) fn check_answer(params: &Value, chosen: Option<&str>) -> Result<(), TierRefusal> {
    use cortexkit_role_routing::service_tier::{check_chosen, ServiceTier};

    let asked = asked(params);
    let decided = params.get("decision_id").is_some_and(|id| !id.is_null());
    let allowed = match asked {
        // `check_chosen(None, ..)` accepts any level: it covers decisions routing's own settings
        // made. Here nobody asked for a paid level.
        None => matches!(chosen, None | Some("standard")),
        Some(asked) if decided => ServiceTier::parse(asked).is_some() && chosen == Some(asked),
        Some(asked) => {
            ServiceTier::parse(asked).is_some_and(|asked| check_chosen(Some(asked), chosen))
        }
    };
    if allowed {
        return Ok(());
    }
    Err(TierRefusal::Answer {
        asked: asked.map(str::to_owned),
        chosen: chosen.map(str::to_owned),
    })
}
