/// Routing's refusal to continue a run, as the run's error tells its caller.
pub(super) fn answer(
    refusal: cortexkit_role_routing::account_continue::ContinueRefusal,
) -> broca_protocol::error::AccountContinueAnswer {
    let mut answer = broca_protocol::error::AccountContinueAnswer {
        routing_code: refusal.routing_code,
        until_ms: None,
        reason: refusal.detail["reason"].as_str().map(str::to_owned),
        spend_limit: None,
    };
    if answer.is_concurrency_refusal() {
        answer.until_ms = refusal.detail["reset_at_ms"].as_u64();
    }
    answer
}
