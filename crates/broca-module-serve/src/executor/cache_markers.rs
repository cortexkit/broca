//! Warning for paid cache breakpoints on a single-call run that cannot read them back.

/// Report that THIS RUN pays a marker write premium it cannot itself read back.
///
/// Markers cost tokens to write and repay on a later request that re-sends the same prefix.
/// A run declaring no tools makes exactly one provider call, so nothing later in THIS run
/// can read what it wrote.
///
/// IT DOES NOT FOLLOW THAT THE WRITE IS WASTED, and the earlier wording of this warning said
/// it was. Anthropic's prompt cache is server-side and keyed on the CONTENT PREFIX -- not on
/// a session, a run, or a connection -- so a later run re-sending the same leading bytes hits
/// the cache this run wrote, within its TTL. ALF's spec aggregator is exactly that shape: a
/// fold header re-sent across rounds, each round a separate tool-less run, every round after
/// the first reading the first one's write. The old text told them their intended use was
/// impossible (2026-09-05).
///
/// So the honest scope is one run, and broca cannot see past it: whether a later request
/// re-sends this prefix is the caller's plan, not a fact available here. Report the premium,
/// name the condition that repays it, and let the caller decide.
///
/// This only reports. The cache shape is the caller's decision, and refusing the request
/// here would trade a rare, recoverable waste for a permanent ambiguity about who decides
/// it on a path where byte-stability matters. Hint policies are exempt -- they carry a
/// cache key rather than paid breakpoints, so a single-step run costs nothing extra.
pub(super) fn single_call_cache_marker_ttl(
    policy: &Option<broca_provider::wire::CachePolicy>,
    tools: &[broca_protocol::request::Tool],
) -> Option<broca_provider::wire::CacheTtl> {
    let policy = policy.as_ref()?;
    if !tools.is_empty() {
        return None;
    }
    let broca_provider::wire::CacheClass::Markers { ttl, omit_ttl, .. } = &policy.class else {
        return None;
    };
    // Only the no-request Anthropic default sets `omit_ttl`. That policy is broca's own
    // choice, applied to every such send, so a warning addressed to a caller about markers
    // they "requested" would be both wrong and on nearly every tool-less send.
    if *omit_ttl {
        return None;
    }
    Some(*ttl)
}

pub(super) fn warn_single_call_cache_markers(
    policy: &Option<broca_provider::wire::CachePolicy>,
    tools: &[broca_protocol::request::Tool],
) {
    if let Some(ttl) = single_call_cache_marker_ttl(policy, tools) {
        tracing::warn!(
            target: "cache",
            ttl = ?ttl,
            "cache markers requested on a run with no tools; this run makes one provider call, so it pays the write premium without reading it back -- expected if a later request re-sends the same prefix within the ttl, wasted if not"
        );
    }
}
