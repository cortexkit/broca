//! Mode selection and catalog resolution happen at the caller. This check must
//! run before queueing or recording a compaction send's resolved configuration.

pub fn check_context_limit(
    on_contract: bool,
    manifest: Option<&broca_records::record::PlanManifest>,
    context_limit: Option<u64>,
) -> Result<(), crate::RunError> {
    if on_contract
        && manifest.is_some_and(crate::compaction::has_compaction)
        && context_limit.is_none()
    {
        return Err(crate::RunError::CompactionContextLimitMissing);
    }
    Ok(())
}
