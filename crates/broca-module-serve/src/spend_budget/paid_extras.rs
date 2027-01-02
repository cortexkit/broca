use broca_catalog::runtime::CatalogSnapshot;
use broca_protocol::spend_budget::MAX_NANOS;
use broca_session_loop::paid_extras::CreditRequest;

pub(crate) fn quote(catalog: &CatalogSnapshot, request: CreditRequest<'_>) -> Option<u64> {
    let method = request.auth_method?;
    let at = i64::try_from(request.at_ms).ok()?;
    let price = |usage| {
        catalog
            .credit_estimate(
                request.provider,
                request.model,
                method,
                request.level,
                at,
                usage,
            )
            .map(|quote| quote.total_nanos)
    };
    let cost = price(request.usage)?;
    let cost = match request.alternative {
        Some(usage) => cost.max(price(usage)?),
        None => cost,
    };
    Some(cost.min(MAX_NANOS))
}
